use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::Path,
    sync::Mutex,
};

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};
use uuid::Uuid;

use crate::runner::QueuedJob;

#[derive(Debug, Clone)]
pub struct StoredJob {
    pub repo: String,
    pub job_id: u64,
    pub profile: String,
    pub runner_name: String,
    pub runner_id: Option<u64>,
    pub finished: bool,
    pub provisioning_since: Option<i64>,
    pub container_since: Option<i64>,
}

#[derive(Debug)]
pub struct UncertainAttempt {
    pub repo: String,
    pub job_id: u64,
    pub runner_name: String,
    pub runner_id: Option<u64>,
    pub archived_at: i64,
    pub last_checked: Option<i64>,
}

pub struct JobStore {
    connection: Mutex<Connection>,
    _lock: Option<File>,
}

impl JobStore {
    pub fn verify_path(path: &Path) -> Result<()> {
        let parent = path
            .parent()
            .context("Chemin de base de données invalide")?;
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        let probe = parent.join(format!(".queue-check-{}", Uuid::new_v4().simple()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&probe)
            .with_context(|| {
                format!(
                    "Le répertoire {} n'est pas accessible en écriture",
                    parent.display()
                )
            })?;
        let written = file
            .write_all(b"queue-check")
            .and_then(|()| file.sync_all());
        drop(file);
        fs::remove_file(&probe).context("Impossible de supprimer le fichier de vérification")?;
        written.context("Impossible d'écrire dans le répertoire de la file")?;
        if path
            .try_exists()
            .context("Impossible de vérifier la base de jobs")?
        {
            OpenOptions::new()
                .read(true)
                .write(true)
                .open(path)
                .context("La base de jobs n'est pas accessible en lecture et écriture")?;
            let connection =
                Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                    .context("Impossible de lire la base de jobs")?;
            let result: String =
                connection.query_row("PRAGMA quick_check", [], |row| row.get(0))?;
            anyhow::ensure!(result == "ok", "Base de jobs endommagée : {result}");
        }
        Ok(())
    }

    pub fn open(path: &Path) -> Result<Self> {
        let parent = path
            .parent()
            .context("Chemin de base de données invalide")?;
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).with_context(|| {
                format!("Impossible de créer le répertoire {}", parent.display())
            })?;
        }
        let mut lock_path = path.as_os_str().to_os_string();
        lock_path.push(".lock");
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let lock = options
            .open(&lock_path)
            .with_context(|| format!("Impossible d'ouvrir le verrou de {}", path.display()))?;
        lock.try_lock().with_context(|| {
            format!(
                "La file {} est déjà utilisée par une autre instance",
                path.display()
            )
        })?;
        options.open(path).with_context(|| {
            format!("Impossible de créer la base de données {}", path.display())
        })?;
        let connection = Connection::open(path)
            .with_context(|| format!("Impossible d'ouvrir la base {}", path.display()))?;
        Self::initialize(connection, Some(lock))
    }

    fn initialize(connection: Connection, lock: Option<File>) -> Result<Self> {
        connection.execute_batch(
            "PRAGMA journal_mode=DELETE;
             PRAGMA synchronous=FULL;
             CREATE TABLE IF NOT EXISTS jobs (
                 repo TEXT NOT NULL,
                 job_id TEXT NOT NULL,
                 profile TEXT,
                 runner_name TEXT,
                 runner_id TEXT,
                 finished INTEGER NOT NULL DEFAULT 0,
                 finished_at INTEGER,
                 provisioning_since INTEGER,
                 container_since INTEGER,
                 PRIMARY KEY (repo, job_id)
             );
             CREATE TABLE IF NOT EXISTS runner_cleanup (
                 repo TEXT NOT NULL,
                 runner_id TEXT NOT NULL,
                 PRIMARY KEY (repo, runner_id)
             );
             CREATE TABLE IF NOT EXISTS health_probe (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 counter INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS uncertain_attempts (
                 repo TEXT NOT NULL,
                 job_id TEXT NOT NULL,
                 runner_name TEXT NOT NULL,
                 runner_id TEXT,
                 archived_at INTEGER NOT NULL,
                 last_checked INTEGER,
                 PRIMARY KEY (repo, runner_name)
             );",
        )?;
        let last_checked_column: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('uncertain_attempts') WHERE name = 'last_checked')",
            [],
            |row| row.get(0),
        )?;
        if !last_checked_column {
            connection.execute(
                "ALTER TABLE uncertain_attempts ADD COLUMN last_checked INTEGER",
                [],
            )?;
        }
        let provisioning_column: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('jobs') WHERE name = 'provisioning_since')",
            [],
            |row| row.get(0),
        )?;
        if !provisioning_column {
            connection.execute("ALTER TABLE jobs ADD COLUMN provisioning_since INTEGER", [])?;
        }
        let container_column: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('jobs') WHERE name = 'container_since')",
            [],
            |row| row.get(0),
        )?;
        if !container_column {
            connection.execute("ALTER TABLE jobs ADD COLUMN container_since INTEGER", [])?;
        }
        let finished_at_column: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('jobs') WHERE name = 'finished_at')",
            [],
            |row| row.get(0),
        )?;
        if !finished_at_column {
            connection.execute("ALTER TABLE jobs ADD COLUMN finished_at INTEGER", [])?;
            connection.execute(
                "UPDATE jobs SET finished_at = ?1 WHERE finished = 1",
                params![chrono::Utc::now().timestamp()],
            )?;
        }
        Ok(Self {
            connection: Mutex::new(connection),
            _lock: lock,
        })
    }

    #[cfg(test)]
    pub fn memory() -> Result<Self> {
        Self::initialize(Connection::open_in_memory()?, None)
    }

    pub fn check_writable(&self) -> Result<()> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        connection.execute(
            "INSERT INTO health_probe (id, counter) VALUES (1, 1)
             ON CONFLICT(id) DO UPDATE SET counter = (counter + 1) % 1000000",
            [],
        )?;
        Ok(())
    }

    pub fn enqueue(&self, job: &QueuedJob) -> Result<bool> {
        let runner_name = new_runner_name();
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        let inserted = connection.execute(
            "INSERT OR IGNORE INTO jobs (repo, job_id, profile, runner_name)
             VALUES (?1, ?2, ?3, ?4)",
            params![
                job.repo,
                job.job_id.to_string(),
                job.profile.label,
                runner_name
            ],
        )?;
        Ok(inserted != 0)
    }

    pub fn finish(&self, repo: &str, job_id: u64) -> Result<()> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        connection.execute(
            "INSERT INTO jobs (repo, job_id, finished, finished_at) VALUES (?1, ?2, 1, ?3)
             ON CONFLICT(repo, job_id) DO UPDATE SET finished = 1, finished_at = COALESCE(finished_at, excluded.finished_at)",
            params![repo, job_id.to_string(), chrono::Utc::now().timestamp()],
        )?;
        Ok(())
    }

    pub fn set_runner_id(&self, repo: &str, job_id: u64, runner_id: Option<u64>) -> Result<()> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        let count = connection.execute(
            "UPDATE jobs SET runner_id = ?3, provisioning_since = NULL WHERE repo = ?1 AND job_id = ?2",
            params![repo, job_id.to_string(), runner_id.map(|id| id.to_string())],
        )?;
        anyhow::ensure!(count == 1, "Job absent de la base");
        Ok(())
    }

    pub fn set_provisioning(&self, repo: &str, job_id: u64, since: Option<i64>) -> Result<()> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        let count = connection.execute(
            "UPDATE jobs SET provisioning_since = ?3 WHERE repo = ?1 AND job_id = ?2",
            params![repo, job_id.to_string(), since],
        )?;
        anyhow::ensure!(count == 1, "Job absent de la base");
        Ok(())
    }

    pub fn set_container_since(&self, repo: &str, job_id: u64, since: Option<i64>) -> Result<()> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        let count = connection.execute(
            "UPDATE jobs SET container_since = ?3 WHERE repo = ?1 AND job_id = ?2",
            params![repo, job_id.to_string(), since],
        )?;
        anyhow::ensure!(count == 1, "Job absent de la base");
        Ok(())
    }

    pub fn archive_uncertain(&self, job: &StoredJob) -> Result<()> {
        let mut connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        let transaction = connection.transaction()?;
        let inserted = transaction.execute(
            "INSERT INTO uncertain_attempts (repo, job_id, runner_name, runner_id, archived_at)
             SELECT repo, job_id, runner_name, runner_id, ?4 FROM jobs
             WHERE repo = ?1 AND job_id = ?2 AND runner_name = ?3",
            params![
                job.repo,
                job.job_id.to_string(),
                job.runner_name,
                chrono::Utc::now().timestamp()
            ],
        )?;
        anyhow::ensure!(inserted == 1, "Tentative incertaine absente de la base");
        let name = new_runner_name();
        transaction.execute(
            "UPDATE jobs SET runner_name = ?3, runner_id = NULL, provisioning_since = NULL,
             container_since = NULL WHERE repo = ?1 AND job_id = ?2",
            params![job.repo, job.job_id.to_string(), name],
        )?;
        transaction.commit()?;
        Ok(())
    }

    pub fn uncertain_attempts(&self) -> Result<Vec<UncertainAttempt>> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        let mut stmt = connection.prepare(
            "SELECT repo, job_id, runner_name, runner_id, archived_at, last_checked FROM uncertain_attempts",
        )?;
        let rows = stmt.query_map([], |row| {
            let parse = |value: String, column| {
                value.parse::<u64>().map_err(|error| {
                    rusqlite::Error::FromSqlConversionFailure(
                        column,
                        rusqlite::types::Type::Text,
                        Box::new(error),
                    )
                })
            };
            let runner_id: Option<String> = row.get(3)?;
            Ok(UncertainAttempt {
                repo: row.get(0)?,
                job_id: parse(row.get(1)?, 1)?,
                runner_name: row.get(2)?,
                runner_id: runner_id.map(|value| parse(value, 3)).transpose()?,
                archived_at: row.get(4)?,
                last_checked: row.get(5)?,
            })
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn clear_uncertain(&self, repo: &str, runner_name: &str) -> Result<()> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        connection.execute(
            "DELETE FROM uncertain_attempts WHERE repo = ?1 AND runner_name = ?2",
            params![repo, runner_name],
        )?;
        Ok(())
    }

    pub fn checked_uncertain(&self, repo: &str, runner_name: &str, timestamp: i64) -> Result<()> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        connection.execute(
            "UPDATE uncertain_attempts SET last_checked = ?3 WHERE repo = ?1 AND runner_name = ?2",
            params![repo, runner_name, timestamp],
        )?;
        Ok(())
    }

    pub fn get(&self, repo: &str, job_id: u64) -> Result<Option<StoredJob>> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        let mut stmt = connection.prepare(
            "SELECT repo, job_id, profile, runner_name, runner_id, finished, provisioning_since, container_since
             FROM jobs WHERE repo = ?1 AND job_id = ?2 AND profile IS NOT NULL",
        )?;
        stmt.query_row(params![repo, job_id.to_string()], read_job)
            .optional()
            .context("Lecture du job dans SQLite impossible")
    }

    pub fn pending(&self) -> Result<Vec<StoredJob>> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        let mut stmt = connection.prepare(
            "SELECT repo, job_id, profile, runner_name, runner_id, finished, provisioning_since, container_since
             FROM jobs WHERE profile IS NOT NULL AND (finished = 0 OR runner_id IS NOT NULL OR provisioning_since IS NOT NULL OR container_since IS NOT NULL)",
        )?;
        let jobs = stmt
            .query_map([], read_job)?
            .collect::<rusqlite::Result<_>>()?;
        Ok(jobs)
    }

    pub fn remember_cleanup(&self, repo: &str, runner_id: u64) -> Result<()> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        connection.execute(
            "INSERT OR IGNORE INTO runner_cleanup (repo, runner_id) VALUES (?1, ?2)",
            params![repo, runner_id.to_string()],
        )?;
        Ok(())
    }

    pub fn cleanups(&self) -> Result<Vec<(String, u64)>> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        let mut stmt = connection.prepare("SELECT repo, runner_id FROM runner_cleanup")?;
        let rows = stmt.query_map([], |row| {
            let repo = row.get(0)?;
            let value: String = row.get(1)?;
            let runner_id = value.parse().map_err(|error| {
                rusqlite::Error::FromSqlConversionFailure(
                    1,
                    rusqlite::types::Type::Text,
                    Box::new(error),
                )
            })?;
            Ok((repo, runner_id))
        })?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn purge_finished(&self, before: i64) -> Result<usize> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(connection.execute(
            "DELETE FROM jobs WHERE finished = 1 AND finished_at < ?1 AND runner_id IS NULL
             AND provisioning_since IS NULL AND container_since IS NULL",
            params![before],
        )?)
    }

    pub fn clear_cleanup(&self, repo: &str, runner_id: u64) -> Result<()> {
        let connection = self.connection.lock().map_err(|e| anyhow::anyhow!("{e}"))?;
        connection.execute(
            "DELETE FROM runner_cleanup WHERE repo = ?1 AND runner_id = ?2",
            params![repo, runner_id.to_string()],
        )?;
        Ok(())
    }
}

fn new_runner_name() -> String {
    format!("yeet-runner-{}", Uuid::new_v4().simple())
}

fn read_job(row: &rusqlite::Row<'_>) -> rusqlite::Result<StoredJob> {
    fn id(value: String, column: usize) -> rusqlite::Result<u64> {
        value.parse().map_err(|error| {
            rusqlite::Error::FromSqlConversionFailure(
                column,
                rusqlite::types::Type::Text,
                Box::new(error),
            )
        })
    }
    let runner_id: Option<String> = row.get(4)?;
    Ok(StoredJob {
        repo: row.get(0)?,
        job_id: id(row.get(1)?, 1)?,
        profile: row.get(2)?,
        runner_name: row.get(3)?,
        runner_id: runner_id.map(|value| id(value, 4)).transpose()?,
        finished: row.get(5)?,
        provisioning_since: row.get(6)?,
        container_since: row.get(7)?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RunnerProfile;

    fn job() -> QueuedJob {
        QueuedJob {
            repo: "octo/repo".into(),
            job_id: 42,
            profile: RunnerProfile {
                label: "yeet".into(),
                ..Default::default()
            },
        }
    }

    #[test]
    fn persists_deduplicates_and_preserves_terminal_events() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.sqlite3");
        let store = JobStore::open(&path).unwrap();
        assert!(JobStore::open(&path).is_err());
        assert!(store.enqueue(&job()).unwrap());
        assert!(!store.enqueue(&job()).unwrap());
        store.set_runner_id("octo/repo", 42, Some(7)).unwrap();
        drop(store);
        let store = JobStore::open(&path).unwrap();
        assert_eq!(store.pending().unwrap()[0].runner_id, Some(7));
        store.finish("octo/repo", 42).unwrap();
        assert!(!store.enqueue(&job()).unwrap());
        assert!(store.get("octo/repo", 42).unwrap().unwrap().finished);
        store.set_runner_id("octo/repo", 42, None).unwrap();
        assert!(store.pending().unwrap().is_empty());
        store.finish("octo/repo", 43).unwrap();
        let mut stale = job();
        stale.job_id = 43;
        assert!(!store.enqueue(&stale).unwrap());
    }

    #[test]
    fn verify_path_checks_database_integrity_and_parent_directory() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("jobs.sqlite3");
        JobStore::verify_path(&path).unwrap();
        drop(JobStore::open(&path).unwrap());
        JobStore::verify_path(&path).unwrap();
        fs::write(&path, b"not a sqlite database").unwrap();
        assert!(JobStore::verify_path(&path).is_err());
        assert!(JobStore::verify_path(&dir.path().join("missing/jobs.sqlite3")).is_err());
    }

    #[test]
    fn write_probe_detects_read_only_database() {
        let connection = Connection::open_in_memory().unwrap();
        let store = JobStore::initialize(connection, None).unwrap();
        store.check_writable().unwrap();
        store
            .connection
            .lock()
            .unwrap()
            .execute_batch("PRAGMA query_only = ON")
            .unwrap();
        assert!(store.check_writable().is_err());
    }

    #[test]
    fn purge_preserves_unfinished_work_and_pending_cleanup() {
        let store = JobStore::memory().unwrap();
        store.enqueue(&job()).unwrap();
        store.finish("octo/repo", 42).unwrap();
        store.set_runner_id("octo/repo", 42, Some(7)).unwrap();
        store.finish("octo/repo", 43).unwrap();
        let cutoff = chrono::Utc::now().timestamp() + 1;
        assert_eq!(store.purge_finished(cutoff).unwrap(), 1);
        assert!(store.get("octo/repo", 42).unwrap().is_some());
        store.set_runner_id("octo/repo", 42, None).unwrap();
        assert_eq!(store.purge_finished(cutoff).unwrap(), 1);
        assert!(store.get("octo/repo", 42).unwrap().is_none());
    }
}
