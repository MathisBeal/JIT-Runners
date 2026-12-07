# gh-jit-orchestrator

Orchestrateur de runners GitHub Actions **éphémères** basés sur la
[configuration JIT](https://docs.github.com/en/rest/actions/self-hosted-runners#create-configuration-for-a-just-in-time-runner-for-a-repository).

À chaque événement `workflow_job` en statut `queued` portant le label configuré (`jit` par défaut),
l'orchestrateur :

1. génère une configuration JIT via une GitHub App ;
2. lance un conteneur Docker isolé exécutant le runner (une seule exécution de job) ;
3. attend la fin du conteneur puis le supprime.

Le nombre de runners simultanés est limité, les jobs excédentaires sont mis en file d'attente.

## Fonctionnement

| Élément | Comportement |
|---|---|
| Sécurité webhook | Signature `X-Hub-Signature-256` vérifiée (HMAC SHA-256, temps constant) |
| Token GitHub | Token d'installation mis en cache ~50 min |
| Isolation | `cap_drop=ALL`, `no-new-privileges`, limite mémoire stricte (sans swap), `_work` en tmpfs |
| Timeout | Conteneur détruit après `RUNNER_TIMEOUT_MINUTES`, runner désenregistré de GitHub |
| Échec de démarrage | Conteneur supprimé et enregistrement du runner nettoyé côté GitHub |
| Redémarrage | Les conteneurs encore actifs sont repris, les conteneurs terminés sont supprimés |
| Arrêt | Arrêt propre sur `SIGTERM` / `Ctrl+C` |

Endpoints HTTP :

- `POST /webhook` : réception des webhooks GitHub ;
- `GET /healthz` : sonde de santé.

## Prérequis

- Docker accessible par l'utilisateur du service ;
- une GitHub App avec la permission **Administration : read & write** sur les dépôts,
  abonnée à l'événement **Workflow job**, et installée sur les dépôts concernés.

## Configuration

Toutes les options sont lisibles depuis l'environnement, un fichier `.env` dans le répertoire
courant, ou en argument (`gh-jit-orchestrator serve --help`). Voir [`.env.example`](.env.example).

| Variable | Défaut | Description |
|---|---|---|
| `WEBHOOK_SECRET` | *(obligatoire)* | Secret du webhook GitHub |
| `GITHUB_APP_ID` | *(obligatoire)* | ID (ou Client ID) de la GitHub App |
| `GITHUB_INSTALLATION_ID` | *(obligatoire)* | ID d'installation de la GitHub App |
| `PRIVATE_KEY_PATH` | `/opt/github-orchestrator/private-key.pem` | Clé privée de la GitHub App |
| `GITHUB_API_URL` | `https://api.github.com` | URL de l'API (GitHub Enterprise Server) |
| `BIND_ADDR` | `127.0.0.1:8000` | Adresse d'écoute |
| `MAX_CONCURRENT_RUNNERS` | `2` | Runners simultanés maximum |
| `RUNNER_IMAGE` | `ghcr.io/actions/actions-runner:latest` | Image du runner (téléchargée au démarrage si absente) |
| `JOB_LABEL` | `jit` | Label de job déclenchant un runner |
| `RUNNER_LABELS` | `self-hosted,linux,jit` | Labels des runners créés |
| `RUNNER_GROUP_ID` | `1` | Groupe de runners |
| `RUNNER_MEMORY_MB` | `4096` | Limite mémoire d'un runner |
| `RUNNER_WORK_TMPFS_SIZE` | `2G` | Taille du tmpfs de travail |
| `RUNNER_TIMEOUT_MINUTES` | `360` | Durée de vie maximale d'un runner |
| `LOG_DIR` | `logs` | Répertoire des fichiers de logs |
| `LOG_RETENTION_DAYS` | `7` | Nombre de jours de logs conservés |
| `LOG_LEVEL` | `info` | Filtre [`EnvFilter`](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html), ex. `info,tower_http=debug` |

## Logs

Les logs sont écrits à la fois :

- sur la sortie standard (donc dans `journalctl -u gh-jit-orchestrator` sous systemd) ;
- dans `LOG_DIR/gh-jit-orchestrator.AAAA-MM-JJ.log`, avec une rotation quotidienne.
  Seuls les `LOG_RETENTION_DAYS` fichiers les plus récents sont conservés.

Les logs propres aux conteneurs Docker sont gérés par le démon Docker
(voir [`deploy/docker-daemon.json`](deploy/docker-daemon.json) pour limiter leur taille).

## Utilisation

```sh
# Vérifie configuration, clé privée, authentification GitHub et Docker
gh-jit-orchestrator verify

# Démarre le serveur
gh-jit-orchestrator serve
```

Exemple de workflow ciblant ces runners : [`.github/workflows/test-jit.yml`](.github/workflows/test-jit.yml).

## Déploiement (systemd)

```sh
cargo build --release
sudo useradd --system --home /opt/github-orchestrator github-orchestrator
sudo install -d -o github-orchestrator -g github-orchestrator /opt/github-orchestrator
sudo install -m 755 target/release/gh-jit-orchestrator /opt/github-orchestrator/
sudo install -m 600 -o github-orchestrator .env /opt/github-orchestrator/.env
sudo install -m 600 -o github-orchestrator private-key.pem /opt/github-orchestrator/
sudo install -m 644 deploy/gh-jit-orchestrator.service /etc/systemd/system/
sudo -u github-orchestrator sh -c 'cd /opt/github-orchestrator && set -a && . ./.env && ./gh-jit-orchestrator verify'
sudo systemctl daemon-reload
sudo systemctl enable --now gh-jit-orchestrator
```

Sous systemd, les fichiers de logs sont écrits dans `/var/log/gh-jit-orchestrator`.

Le serveur écoute en local : exposez `/webhook` via un reverse proxy HTTPS (nginx, Caddy…).

## Développement

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
```
