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
| Isolation | `cap_drop=ALL`, `no-new-privileges`, limite mémoire stricte (sans swap), `_work` en tmpfs par défaut |
| Timeout | Conteneur détruit après `runners.timeout_minutes`, runner désenregistré de GitHub |
| Échec de démarrage | Conteneur supprimé et enregistrement du runner nettoyé côté GitHub |
| Redémarrage | Les conteneurs encore actifs sont repris, les conteneurs terminés sont supprimés |
| File des jobs | SQLite persistante, déduplication et nouvelles tentatives après erreur |
| Réconciliation | Recherche des jobs en attente sur GitHub au démarrage puis toutes les cinq minutes |
| Arrêt | Arrêt propre sur `SIGTERM` / `Ctrl+C` |

Endpoints HTTP :

- `POST /webhook` : réception des webhooks GitHub ;
- `GET /healthz` : sonde de vie HTTP ;
- `GET /readyz` : état de SQLite, du dispatcher et de la dernière réconciliation GitHub.

`/readyz` répond en JSON avec `status`, `sqlite`, `dispatcher` et `github_reconciliation`.
Chaque composant vaut `ok`, `error`, `unknown` ou `stale` (état trop ancien). La réponse est
`200` seulement si tous les composants sont `ok`, sinon `503`. Au démarrage, les vérifications
peuvent encore être `unknown`. SQLite est testé en écriture toutes les 30 secondes ; l'état GitHub
reflète la dernière réconciliation complète, sans requête GitHub supplémentaire par sonde.
Une réconciliation dont l'état dépasse deux intervalles configurés plus une minute est considérée
comme périmée ; une réconciliation très longue peut donc temporairement dégrader la sonde.
Ces endpoints ne sont pas authentifiés : ne les exposez qu'à votre supervision de confiance.
Une sonde dégradée ne bloque pas la réception des webhooks et ne doit pas à elle seule provoquer
un redémarrage en boucle pendant une panne GitHub.

## Prérequis

- un serveur Linux x86_64 avec systemd (glibc ≥ 2.35 : Debian 12+, Ubuntu 22.04+, RHEL 10+…) ;
- [Docker Engine](https://docs.docker.com/engine/install/) ;
- une URL HTTPS publique joignable par GitHub (reverse proxy vers `127.0.0.1:8000`) ;
- une GitHub App (voir ci-dessous).

## Configuration

Le service lit un fichier TOML : `config.toml` dans le répertoire courant par défaut, ou le chemin
indiqué par `--config`. Voir [`config.example.toml`](config.example.toml). Il contient le secret du
webhook : ne le commitez pas, et limitez l'accès au compte du service (`chmod 600`). La clé privée
reste dans un fichier PEM séparé.

| Clé TOML | Défaut | Description |
|---|---|---|
| `github.webhook_secret` | *(obligatoire)* | Secret du webhook GitHub |
| `github.app_id` | *(obligatoire)* | ID ou Client ID de la GitHub App, chaîne de caractères |
| `github.installation_id` | *(obligatoire)* | ID d'installation de la GitHub App |
| `github.private_key_path` | `/opt/github-orchestrator/private-key.pem` | Chemin de la clé privée |
| `github.api_url` | `https://api.github.com` | URL de l'API GitHub |
| `server.bind_addr` | `127.0.0.1:8000` | Adresse d'écoute |
| `queue.database_path` | `/var/lib/gh-jit-orchestrator/jobs.sqlite3` | Base SQLite persistante des jobs et nettoyages |
| `queue.reconcile_minutes` | `5` | Intervalle entre les recherches de jobs sur GitHub |
| `runners.max_concurrent` | `2` | Runners simultanés maximum |
| `runners.group_id` | `1` | Groupe de runners |
| `runners.memory_mb` | `4096` | Limite mémoire par runner, en Mio |
| `runners.work_tmpfs_size` | `2G` | Taille maximale du tmpfs de travail ; `"0"` le désactive |
| `runners.timeout_minutes` | `360` | Durée de vie maximale d'un runner |
| `profiles.<label>.image` | *(au moins un profil obligatoire)* | Image Docker associée au label |
| `profiles.<label>.aliases` | `[]` | Autres labels permettant de sélectionner le même profil |
| `profiles.<label>.refresh_cron` | *(désactivé)* | Planification du pull de l'image en UTC, au format cron à cinq champs |
| `profiles.<label>.max_concurrent` | `runners.max_concurrent` | Limite de runners simultanés pour ce profil |
| `profiles.<label>.memory_mb` | `runners.memory_mb` | Limite mémoire d'un runner de ce profil, en Mio |
| `profiles.<label>.work_tmpfs_size` | `runners.work_tmpfs_size` | Taille du tmpfs pour ce profil ; `"0"` le désactive |
| `profiles.<label>.exclusive` | `false` | N'exécute ce profil qu'en l'absence de tout autre runner géré |
| `logs.directory` | `/var/log/gh-jit-orchestrator` | Répertoire des fichiers de logs |
| `logs.retention_days` | `7` | Nombre de jours de logs conservés |
| `logs.level` | `info` | Filtre [`EnvFilter`](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html) |

### Stockage du dossier de travail

Par défaut, `/home/runner/_work` est monté en tmpfs : les fichiers occupent de la mémoire et
comptent dans la limite `runners.memory_mb`, en plus des processus du runner. Pour utiliser le
stockage Docker à la place, configurez :

```toml
[runners]
work_tmpfs_size = "0"
```

Une taille non nulle est un entier d'octets, éventuellement suivi de `K`, `M` ou `G`
(par exemple `"2G"`), ou un pourcentage entier de 1 à 100 (par exemple `"25%"`).
Le pourcentage est calculé par Linux sur la mémoire physique de l'hôte ; la limite mémoire Docker
du runner reste applicable.

Le dossier utilise alors la couche inscriptible du conteneur, sauf si l'image ou Docker y prévoit
un autre montage. Cette couche est supprimée avec le conteneur. Prévoyez suffisamment d'espace
disque pour les builds simultanés (jusqu'à `runners.max_concurrent` fois la taille d'un build,
en plus des images et des logs). La limite mémoire reste appliquée aux processus et au cache.

## Logs

Les logs sont écrits à la fois :

- sur la sortie standard (donc dans `journalctl -u gh-jit-orchestrator` sous systemd) ;
- dans `logs.directory/gh-jit-orchestrator.AAAA-MM-JJ.log`, avec une rotation quotidienne
  et une rétention définie par `logs.retention_days`.

Les fichiers expirés sont purgés au démarrage puis toutes les heures, d'après leur dernière
écriture. Une interruption du service ou une erreur de suppression peut retarder la purge.

Les logs propres aux conteneurs Docker sont gérés par le démon Docker
(voir [`deploy/docker-daemon.json`](deploy/docker-daemon.json) pour limiter leur taille).

La commande `verify` n'écrit ses logs que dans la console.

La file est enregistrée avant l'acquittement du webhook. Les événements `in_progress` et
`completed` empêchent un job en attente de démarrer. Les erreurs temporaires sont retentées ;
une recherche périodique sur GitHub retrouve aussi les jobs dont le webhook a été manqué.
La réconciliation exige l'accès Actions en lecture sur les dépôts de l'installation. Les erreurs
et limites API sont journalisées : vérifiez les logs, notamment en cas de restriction d'accès.
Augmentez `queue.reconcile_minutes` si le nombre de dépôts et de workflows rend les appels trop
nombreux pour le quota de l'API GitHub ; les webhooks reçus restent traités immédiatement.
Le fichier SQLite et son verrou doivent être conservés sur un système de fichiers local fiable.
Une seule instance peut utiliser la même base. Les entrées terminées sont conservées au moins
30 jours pour la déduplication, puis purgées si aucun nettoyage n'est en attente. La base doit être
surveillée et sauvegardée avec les autres données du service.
Si une réponse de création GitHub ou Docker est perdue, le service recherche l'objet créé avant
de réessayer et attend au moins 120 secondes avant de conclure à son absence. L'ancienne tentative
est conservée dans SQLite et la suivante reçoit un nouveau nom. Le service recherche les anciens
runners et conteneurs toutes les cinq minutes pendant une heure, puis toutes les heures pendant
une journée, puis chaque jour. Il désenregistre les runners hors ligne et reprend la supervision
des conteneurs retrouvés, sans supprimer un runner actif. La surveillance dure au moins
30 jours et se poursuit si un objet est encore présent ou si GitHub est inaccessible ; après une
dernière vérification sans objet, l'historique expire. Des avertissements apparaissent dans les logs.
Cela réduit les risques sans garantir l'absence de doublons, notamment si un objet apparaît après
l'expiration de cette surveillance ou entre deux vérifications.

## Utilisation

```sh
# Vérifie la configuration, les accès GitHub en lecture et Docker
gh-jit-orchestrator verify

# Démarre le serveur
gh-jit-orchestrator serve
```

Exemple de workflow ciblant ces runners : [`.github/workflows/test-jit.yml`](.github/workflows/test-jit.yml).

### Plusieurs images de runner

Le SI définit les profils autorisés dans le TOML :

```toml
[profiles.jit]
image = "ghcr.io/actions/actions-runner:latest"
aliases = ["jit-prod"]
refresh_cron = "0 3 * * *"

[profiles.jit-rust]
image = "ghcr.io/example/runner-rust:stable"
max_concurrent = 1
memory_mb = 8192
work_tmpfs_size = "0"

# [profiles.jit-heavy]
# image = "ghcr.io/example/runner-heavy:stable"
# exclusive = true
```

Le workflow choisit exactement un profil, par exemple `runs-on: [self-hosted, linux, jit-rust]`.
Un alias choisit le même profil : `runs-on: [self-hosted, linux, jit-prod]` utilise ici `jit`.
On peut aussi demander plusieurs labels d'un même profil.
Un job sans profil connu est ignoré ; si plusieurs profils sont demandés, il est ignoré avec un
avertissement. Les labels sont comparés sans tenir compte de la casse. En mode multi-images,
chaque runner est enregistré avec `self-hosted`, `linux`, le label du profil choisi et tous ses
alias. Les noms et alias doivent être uniques entre tous les profils, même sans distinction de
casse ; `self-hosted` et `linux` sont réservés. Un profil accepte jusqu'à 97 alias.
Tout autre label demandé par un job doit être déclaré comme label ou alias du profil : par exemple,
`[jit, gpu]` est ignoré avec un avertissement si `gpu` n'est pas un alias de `jit`. Déclarez aussi
les labels d'architecture utilisés, comme `x64`, en alias. Ne déclarez une capacité que si l'image
et l'hôte la fournissent réellement.
La commande `verify` vérifie notamment ces règles et les expressions cron.
Elle vérifie aussi la lecture des workflows et runners des dépôts accessibles, mais ne peut pas
confirmer la permission Administration en écriture sans créer de runner.
Deux profils ne peuvent pas utiliser la même référence d'image : utilisez des alias pour proposer
plusieurs labels pour une même image. La configuration est refusée par `verify` et `serve` en cas
de doublon. Les références Docker Hub équivalentes, comme `ubuntu`, `ubuntu:latest` et
`docker.io/library/ubuntu:latest`, sont considérées identiques ; deux tags distincts restent
autorisés, même s'ils pointent actuellement vers la même image.

Les limites propres à un profil sont facultatives. La limite globale `runners.max_concurrent`
continue de s'appliquer à l'ensemble des profils : par exemple, avec une limite globale de 3 et
une limite de 1 pour `jit-rust`, un seul runner `jit-rust` peut tourner parmi les trois. Les alias
d'un profil partagent sa limite.

Un profil `exclusive = true` ne lance qu'un runner à la fois et aucun autre runner géré par ce
service ne peut tourner simultanément. Lorsqu'un job exclusif attend, les nouveaux runners patientent
pendant que les runners actifs terminent, puis le job exclusif démarre. Les runners repris au
redémarrage comptent aussi dans les limites ; si leur profil ne peut pas être identifié, ils sont
considérés comme exclusifs jusqu'à leur fin. Si la suppression d'un conteneur échoue, sa place reste
occupée et la suppression est réessayée. L'exclusivité ne s'applique pas aux autres services ou
conteneurs Docker et suppose une seule instance de l'orchestrateur.

Les nouveaux conteneurs conservent leur échéance et l'identifiant du runner GitHub : après un
redémarrage, leur timeout restant est respecté et le runner est désenregistré si nécessaire.
Pour les anciens conteneurs sans ces informations, le timeout repart au redémarrage et le
désenregistrement automatique n'est pas possible ; un avertissement est émis.

La limite mémoire Docker n'est pas une réservation : dimensionnez la RAM disponible pour les
runners susceptibles de tourner ensemble, leurs tmpfs et le système.

Ne demandez pas seulement les labels communs (`self-hosted`, `linux`), car GitHub peut alors attribuer
le job à n'importe quel runner compatible. Réservez aussi ces labels aux runners appropriés.

Chaque image doit pouvoir exécuter `./run.sh --jitconfig …` depuis son répertoire de travail et
utiliser `/home/runner/_work`. Les images absentes sont téléchargées au démarrage ; une image déjà
présente n'est pas actualisée au démarrage.

`refresh_cron` est facultatif. Il utilise cinq champs (`minute heure jour mois jour-de-semaine`),
en UTC : `0 3 * * *` lance un rafraîchissement chaque jour à 03:00 UTC. Sans ce paramètre, les tags
mobiles ne sont pas actualisés automatiquement. À l'heure prévue, le service attend la fin des
runners utilisant l'image avant de lancer un pull ; les nouveaux jobs utilisant cette même référence
d'image attendent également la fin du rafraîchissement. Si un autre tag pointe vers le même ID
d'image, ses runners actifs sont aussi attendus. Les jobs utilisant d'autres images peuvent continuer
pendant cette attente.

Les anciennes images ne sont pas supprimées automatiquement et peuvent occuper de l'espace disque.
En cas d'échec, l'erreur est journalisée et une nouvelle tentative aura lieu à la prochaine occurrence.
Les occurrences manquées pendant un arrêt ou pendant l'exécution précédente de la même planification
ne sont pas rattrapées. Le
téléchargement de registres privés authentifiés n'est pas encore pris en charge.

## Mise en place

### 1. Créer la GitHub App

Dans *Settings → Developer settings → GitHub Apps → New GitHub App* (de votre compte ou de l'organisation) :

1. **Webhook URL** : `https://<votre-domaine>/webhook`.
2. **Webhook secret** : générez une valeur aléatoire (`openssl rand -hex 32`) et notez-la.
3. **Repository permissions** : *Administration* → **Read and write** (création des runners JIT)
   et *Actions* → **Read-only** (état des jobs et réconciliation).
4. **Subscribe to events** : cochez **Workflow job**.
5. Créez l'App, puis notez l'**App ID** et générez une **clé privée** (fichier `.pem`).
6. *Install App* sur les dépôts concernés. L'**Installation ID** est le nombre à la fin de l'URL
   de la page d'installation (`https://github.com/settings/installations/<ID>`).

### 2. Installer sur le serveur

Téléchargez la dernière archive depuis la page
[Releases](https://github.com/MathisBeal/JIT-Runners/releases/latest), puis :

```sh
VERSION=vX.Y.Z   # remplacer par une version publiée avec la configuration TOML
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
| `config.example.toml` | Modèle de configuration |
| `README.md`, `CHANGELOG.md` | Documentation |

Le script `install.sh` :

- crée l'utilisateur système `github-orchestrator` et l'ajoute au groupe `docker` ;
- installe le binaire dans `/opt/github-orchestrator` ;
- crée `/opt/github-orchestrator/config.toml` depuis le modèle **s'il n'existe pas** (mode 600) ;
- installe et recharge l'unité systemd `gh-jit-orchestrator` ;
- installe `/etc/docker/daemon.json` **s'il n'existe pas** (sinon, à fusionner à la main) ;
- redémarre le service s'il tournait déjà (mise à jour).

### 3. Configurer et démarrer

```sh
sudo nano /opt/github-orchestrator/config.toml  # secret, App ID et Installation ID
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
sont remplacés, `config.toml` et la clé privée sont conservés, et le service est redémarré.
Les runners en cours d'exécution ne sont pas interrompus : ils sont repris au redémarrage.

Pensez à consulter le [CHANGELOG](CHANGELOG.md) et `config.example.toml` pour les nouvelles options.

L'unité systemd autorise l'écriture dans `/var/log/gh-jit-orchestrator` et
`/var/lib/gh-jit-orchestrator`. Pour d'autres chemins de logs ou de base SQLite, adaptez les droits
et la configuration de protection systemd du service.

### Désinstallation

```sh
sudo systemctl disable --now gh-jit-orchestrator
sudo rm /etc/systemd/system/gh-jit-orchestrator.service && sudo systemctl daemon-reload
sudo rm -rf /opt/github-orchestrator /var/log/gh-jit-orchestrator
sudo userdel github-orchestrator
```

La base `/var/lib/gh-jit-orchestrator` est conservée ; supprimez-la séparément si vous ne souhaitez
pas conserver la file ni l'historique de déduplication.

## Développement

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test
./deploy/test-install.sh   # teste le remplacement atomique du binaire par install.sh
cargo run -- serve --config config.toml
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
3. Au merge de cette PR, il crée le tag `vx.y.z` et une release GitHub **brouillon**.
   Le workflow compile ce tag, attache l'archive `.tar.gz` et sa somme SHA-256, puis publie
   automatiquement la release si toutes les étapes réussissent.

Si une étape échoue, la release reste en brouillon. Relancez le job `build` depuis le workflow
en échec ; si nécessaire, lancez manuellement le workflow **Release** depuis `main` avec le tag
du brouillon dans le champ `tag`. La reprise refuse de modifier une release déjà publiée.

Configuration du dépôt GitHub requise :

- *Settings → Actions → General → Workflow permissions* : choisir **Read and write permissions**
  et cocher **Allow GitHub Actions to create and approve pull requests**.
- Optionnel : les PR créées avec le `GITHUB_TOKEN` ne déclenchent pas la CI. Pour que la CI tourne
  sur la PR de release, ajoutez un secret `RELEASE_PLEASE_TOKEN` (PAT *fine-grained* avec les
  permissions *Contents* et *Pull requests* en écriture sur ce dépôt).
