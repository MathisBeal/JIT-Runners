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

- un serveur Linux x86_64 avec systemd (glibc ≥ 2.35 : Debian 12+, Ubuntu 22.04+, RHEL 10+…) ;
- [Docker Engine](https://docs.docker.com/engine/install/) ;
- une URL HTTPS publique joignable par GitHub (reverse proxy vers `127.0.0.1:8000`) ;
- une GitHub App (voir ci-dessous).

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
| `RUNNER_IMAGES` | *(non défini)* | Profils `label=image` séparés par des virgules ; remplace `JOB_LABEL` et `RUNNER_IMAGE` pour la sélection |
| `RUNNER_LABELS` | `self-hosted,linux,jit` | Labels des runners en mode image unique ; ignoré si `RUNNER_IMAGES` est défini |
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

La commande `verify` n'écrit ses logs que dans la console.

## Utilisation

```sh
# Vérifie configuration, clé privée, authentification GitHub et Docker
gh-jit-orchestrator verify

# Démarre le serveur
gh-jit-orchestrator serve
```

Exemple de workflow ciblant ces runners : [`.github/workflows/test-jit.yml`](.github/workflows/test-jit.yml).

### Plusieurs images de runner

Le SI peut configurer une liste explicite de profils dans `.env` :

```ini
RUNNER_IMAGES=jit=ghcr.io/actions/actions-runner:latest,jit-rust=ghcr.io/example/runner-rust:stable,jit-node=ghcr.io/example/runner-node:stable
```

Le workflow choisit exactement un profil, par exemple `runs-on: [self-hosted, linux, jit-rust]`.
Un job sans profil connu est ignoré ; si plusieurs profils sont demandés, il est ignoré avec un
avertissement. Les labels sont comparés sans tenir compte de la casse. En mode multi-images,
chaque runner est enregistré avec `self-hosted`, `linux` et le label du profil choisi.
Les noms de profil `self-hosted` et `linux` sont réservés et refusés.

Sans `RUNNER_IMAGES`, le comportement existant de `JOB_LABEL`, `RUNNER_IMAGE` et `RUNNER_LABELS`
est conservé. En mode multi-images, `RUNNER_LABELS` est ignoré : les labels personnalisés qu'il
contient ne sont pas attribués. Un job demandant un tel label ne pourra pas utiliser ces runners.
Ne demandez pas seulement les labels communs (`self-hosted`, `linux`), car GitHub peut alors attribuer
le job à n'importe quel runner compatible. Réservez aussi ces labels aux runners appropriés.

Chaque image doit pouvoir exécuter `./run.sh --jitconfig …` depuis son répertoire de travail et
utiliser `/home/runner/_work`. Les images absentes sont téléchargées au démarrage ; les tags mobiles
ne sont pas rafraîchis automatiquement. Le téléchargement de registres privés authentifiés n'est pas
encore pris en charge.

## Mise en place

### 1. Créer la GitHub App

Dans *Settings → Developer settings → GitHub Apps → New GitHub App* (de votre compte ou de l'organisation) :

1. **Webhook URL** : `https://<votre-domaine>/webhook`.
2. **Webhook secret** : générez une valeur aléatoire (`openssl rand -hex 32`) et notez-la.
3. **Repository permissions** : *Administration* → **Read and write** (création des runners JIT).
4. **Subscribe to events** : cochez **Workflow job**.
5. Créez l'App, puis notez l'**App ID** et générez une **clé privée** (fichier `.pem`).
6. *Install App* sur les dépôts concernés. L'**Installation ID** est le nombre à la fin de l'URL
   de la page d'installation (`https://github.com/settings/installations/<ID>`).

### 2. Installer sur le serveur

Téléchargez la dernière archive depuis la page
[Releases](https://github.com/MathisBeal/JIT-Runners/releases/latest), puis :

```sh
VERSION=v0.2.0   # à adapter
NAME=gh-jit-orchestrator-${VERSION}-x86_64-linux
curl -fLO "https://github.com/MathisBeal/JIT-Runners/releases/download/${VERSION}/${NAME}.tar.gz"
curl -fLO "https://github.com/MathisBeal/JIT-Runners/releases/download/${VERSION}/${NAME}.tar.gz.sha256"
sha256sum -c "${NAME}.tar.gz.sha256"
tar -xzf "${NAME}.tar.gz"
sudo "./${NAME}/install.sh"
```

L'archive contient :

| Fichier | Rôle |
|---|---|
| `gh-jit-orchestrator` | Le binaire |
| `install.sh` | Script d'installation / de mise à jour |
| `gh-jit-orchestrator.service` | Unité systemd |
| `docker-daemon.json` | Rotation des logs des conteneurs Docker |
| `env.example` | Modèle de configuration |
| `README.md`, `CHANGELOG.md` | Documentation |

Le script `install.sh` :

- crée l'utilisateur système `github-orchestrator` et l'ajoute au groupe `docker` ;
- installe le binaire dans `/opt/github-orchestrator` ;
- crée `/opt/github-orchestrator/.env` depuis le modèle **s'il n'existe pas** ;
- installe et recharge l'unité systemd `gh-jit-orchestrator` ;
- installe `/etc/docker/daemon.json` **s'il n'existe pas** (sinon, à fusionner à la main) ;
- redémarre le service s'il tournait déjà (mise à jour).

### 3. Configurer et démarrer

```sh
sudo nano /opt/github-orchestrator/.env      # WEBHOOK_SECRET, GITHUB_APP_ID, GITHUB_INSTALLATION_ID
sudo install -o github-orchestrator -g github-orchestrator -m 600 \
    private-key.pem /opt/github-orchestrator/private-key.pem

cd /opt/github-orchestrator && sudo -u github-orchestrator ./gh-jit-orchestrator verify
sudo systemctl enable --now gh-jit-orchestrator
```

### 4. Exposer le webhook

Le serveur n'écoute qu'en local. Exemple avec [Caddy](https://caddyserver.com/) (HTTPS automatique) :

```caddyfile
runners.example.com {
    reverse_proxy /webhook 127.0.0.1:8000
}
```

Dans la GitHub App, l'onglet *Advanced → Recent Deliveries* permet de vérifier la réception
(le `ping` initial doit répondre `200`).

### 5. Tester

Lancez manuellement le workflow [`test-jit.yml`](.github/workflows/test-jit.yml) depuis l'onglet *Actions*,
et suivez les logs :

```sh
journalctl -u gh-jit-orchestrator -f
# ou : tail -f /var/log/gh-jit-orchestrator/*.log
```

### Mise à jour

Téléchargez la nouvelle archive et relancez `sudo ./install.sh` : le binaire et l'unité systemd
sont remplacés, `.env` et la clé privée sont conservés, et le service est redémarré.
Les runners en cours d'exécution ne sont pas interrompus : ils sont repris au redémarrage.

Pensez à consulter le [CHANGELOG](CHANGELOG.md) et `env.example` pour les nouvelles options.

### Désinstallation

```sh
sudo systemctl disable --now gh-jit-orchestrator
sudo rm /etc/systemd/system/gh-jit-orchestrator.service && sudo systemctl daemon-reload
sudo rm -rf /opt/github-orchestrator /var/log/gh-jit-orchestrator
sudo userdel github-orchestrator
```

## Développement

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
./deploy/test-install.sh   # teste le remplacement atomique du binaire par install.sh
cargo run -- serve   # lit la configuration dans ./.env
```

### Branches

- `develop` : branche d'intégration. Les branches de travail (`feat/…`, `fix/…`) y sont fusionnées
  par PR, de préférence en *squash merge* avec un titre de PR au format Conventional Commits.
- `main` : branche de release. Elle ne reçoit que des PR `develop` → `main` (en *merge commit*,
  pas en squash, pour que release-please voie chaque commit) et les PR de release.
- Après chaque release, réintégrez `main` dans `develop` (`git switch develop && git merge main`)
  pour récupérer le commit de version et le changelog.

### Commits et releases

Les releases sont entièrement automatisées par [release-please](https://github.com/googleapis/release-please)
([`.github/workflows/release.yml`](.github/workflows/release.yml)) :

1. Les commits arrivant sur `main` doivent suivre [Conventional Commits](https://www.conventionalcommits.org/fr/) :
   - `fix: …` → version corrective (`0.2.0` → `0.2.1`) ;
   - `feat: …` → nouvelle version mineure (`0.2.0` → `0.3.0`) ;
   - `feat!: …` ou un pied de commit `BREAKING CHANGE:` → changement incompatible
     (version mineure tant que le projet est en `0.x`, majeure ensuite) ;
   - `docs:`, `refactor:`, `perf:`, `deps:` apparaissent dans le changelog ;
     `chore:`, `ci:`, `test:`, `style:`, `build:` n'y apparaissent pas.
   En cas de *squash merge*, c'est le titre de la PR qui compte.
2. release-please maintient une PR « chore(main): release x.y.z » qui met à jour
   [`CHANGELOG.md`](CHANGELOG.md), la version de `Cargo.toml` et `Cargo.lock`.
3. Au merge de cette PR, il crée le tag `vx.y.z` et la release GitHub ; le workflow compile alors
   le binaire et y attache l'archive `.tar.gz` et sa somme SHA-256.

Configuration du dépôt GitHub requise :

- *Settings → Actions → General → Workflow permissions* : choisir **Read and write permissions**
  et cocher **Allow GitHub Actions to create and approve pull requests**.
- Optionnel : les PR créées avec le `GITHUB_TOKEN` ne déclenchent pas la CI. Pour que la CI tourne
  sur la PR de release, ajoutez un secret `RELEASE_PLEASE_TOKEN` (PAT *fine-grained* avec les
  permissions *Contents* et *Pull requests* en écriture sur ce dépôt).
