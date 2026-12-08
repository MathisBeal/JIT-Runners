# YEET Runner

<p align="center">
  <img src="assets/yeet-runner-logo.png" alt="Logo YEET Runner" width="160">
</p>

**Des runners GitHub Actions à usage unique, lancés dans Docker à la demande.**

YEET Runner écoute les webhooks GitHub Actions. Lorsqu'un job demande un profil configuré,
il crée un runner [just-in-time (JIT)](https://docs.github.com/en/rest/actions/self-hosted-runners#create-configuration-for-a-just-in-time-runner-for-a-repository)
dans un conteneur Docker. Le runner exécute un seul job, puis son conteneur est supprimé.
Les jobs excédentaires attendent dans une file persistante.

<p align="center">
  <img src="assets/yeet-runner.png" alt="Illustration de runners jetables dans des cartons" width="520">
</p>

## En bref

- **À la demande** : un runner éphémère par job, sans runner permanent à maintenir.
- **Plusieurs profils** : une image, des alias et des limites de ressources par profil.
- **Maîtrise des ressources** : limite globale, limite par profil et exécution exclusive optionnelle.
- **Reprise** : file SQLite persistante, reprise des conteneurs et réconciliation des jobs GitHub.
- **Exploitation** : logs console et fichiers avec rétention, sondes HTTP et service systemd.
- **Images** : téléchargement si absentes et rafraîchissement planifié facultatif.

Le webhook est authentifié par signature HMAC. Les conteneurs ont une limite mémoire sans swap,
`no-new-privileges` et aucune capacité Linux. **Ces mesures ne constituent pas une isolation
complète contre du code hostile** : réservez le service aux dépôts et workflows de confiance,
idéalement sur une machine dédiée. L'utilisateur du service appartient au groupe `docker`,
ce qui lui donne un accès équivalent à root sur l'hôte.

## Fonctionnement

1. Un workflow demande un label, par exemple `yeet`.
2. GitHub envoie un événement `workflow_job` signé à YEET Runner.
3. Le job est enregistré dans SQLite ; dès qu'une place est disponible, YEET Runner demande
   une configuration JIT à la GitHub App et démarre le conteneur du profil correspondant.
4. Le runner traite un job, puis le conteneur et son enregistrement GitHub sont nettoyés.

En cas d'arrêt ou de webhook manqué, le service reprend les conteneurs et recherche périodiquement
les jobs en attente sur GitHub. Les erreurs temporaires sont retentées ; cette approche ne garantit
pas une exécution exactement une fois. Voir [Exploitation](docs/operations.md).

## Installation

### Prérequis

- Un serveur Linux x86_64 avec systemd et glibc ≥ 2.35, par exemple Debian 12 ou Ubuntu 22.04.
- [Docker Engine](https://docs.docker.com/engine/install/) et une machine dimensionnée pour les jobs.
- Un nom de domaine et un reverse proxy HTTPS accessibles par GitHub.
- Une GitHub App installée sur les dépôts autorisés.

### 1. Créer la GitHub App

Dans **Settings → Developer settings → GitHub Apps → New GitHub App** :

1. Renseignez l'URL du webhook : `https://<votre-domaine>/webhook`.
2. Générez un secret avec `openssl rand -hex 32` et renseignez-le comme **Webhook secret**.
3. Accordez les permissions de dépôt **Administration: Read and write** et **Actions: Read-only**.
4. Abonnez l'App à l'événement **Workflow job**.
5. Créez l'App, notez son **App ID** et générez une clé privée PEM.
6. Installez l'App sur les dépôts concernés et notez l'**Installation ID**, indiqué à la fin de
   l'URL de sa page d'installation.

Limitez l'installation et les permissions de l'App aux dépôts nécessaires. Conservez le secret
et la clé privée de manière sécurisée.

### 2. Télécharger et installer

Choisissez une version sur la page [Releases](https://github.com/MathisBeal/YEET-Runner/releases)
et remplacez `vX.Y.Z` ci-dessous par son tag :

```sh
VERSION=vX.Y.Z
NAME=yeet-runner-${VERSION}-x86_64-linux
curl -fLO "https://github.com/MathisBeal/YEET-Runner/releases/download/${VERSION}/${NAME}.tar.gz"
curl -fLO "https://github.com/MathisBeal/YEET-Runner/releases/download/${VERSION}/${NAME}.tar.gz.sha256"
sha256sum -c "${NAME}.tar.gz.sha256"
tar -xzf "${NAME}.tar.gz"
sudo "./${NAME}/install.sh"
```

Le script installe le binaire et le service, crée l'utilisateur `yeet-runner` et prépare les
répertoires de configuration, de logs et de données. Il ne remplace pas une configuration
existante. S'il installe ou propose de modifier la configuration Docker pour la rotation des logs,
suivez son avertissement avant de redémarrer Docker.

### 3. Configurer et démarrer

Renseignez le secret, l'App ID, l'Installation ID et le profil dans
`/opt/yeet-runner/config.toml`. Le modèle complet est disponible dans
[`config.example.toml`](config.example.toml).

```sh
sudo nano /opt/yeet-runner/config.toml
sudo install -o yeet-runner -g yeet-runner -m 600 \
    private-key.pem /opt/yeet-runner/private-key.pem

cd /opt/yeet-runner && sudo -u yeet-runner ./yeet-runner verify
sudo systemctl enable --now yeet-runner
```

La configuration contient le secret : gardez-la en mode `600` et ne la commitez pas.
`verify` contrôle notamment la configuration, les accès GitHub en lecture et Docker ; il ne peut
pas confirmer la permission Administration en écriture sans créer de runner.

### 4. Exposer le webhook

Par défaut, le service écoute uniquement sur `127.0.0.1:8000`. Exemple avec
[Caddy](https://caddyserver.com/) :

```caddyfile
runners.example.com {
    reverse_proxy /webhook 127.0.0.1:8000
}
```

Configurez le DNS et Caddy pour le domaine utilisé dans la GitHub App. Une fois le service
accessible, vérifiez les livraisons dans **Advanced → Recent Deliveries** de l'App ; si nécessaire,
renvoyez le `ping` et vérifiez qu'il reçoit `200`.

### 5. Lancer un job

Avec le profil `[profiles.yeet]` fourni dans l'exemple :

```yaml
jobs:
  build:
    runs-on: [self-hosted, linux, yeet]
    steps:
      - run: echo "Bonjour depuis un runner éphémère"
```

Ajoutez ce job à un workflow de l'un des dépôts accessibles à l'App, puis consultez les logs :

```sh
journalctl -u yeet-runner -f
```

Les labels demandés doivent correspondre à un seul profil et à ses alias. Par exemple,
`[yeet, gpu]` est ignoré si `gpu` n'est pas déclaré comme alias du profil `yeet`.
Ne demandez que des capacités réellement disponibles dans l'image et sur l'hôte.
GitHub peut choisir tout runner possédant **tous** les labels demandés : réservez donc le label
`yeet` à ces runners. Un job demandant seulement `[self-hosted, linux]` peut aussi utiliser un
runner YEET disponible, même s'il n'a pas déclenché sa création.

## Documentation

- [Configuration](docs/configuration.md) : options TOML, profils, alias, mémoire, tmpfs et images.
- [Exploitation](docs/operations.md) : santé, logs, file persistante, mises à jour et désinstallation.
- [Développement et releases](docs/development.md) : tests, branches et publication.
- [Historique des versions](CHANGELOG.md).

La commande `yeet-runner --config <chemin> verify` permet de vérifier un autre fichier de
configuration ; `yeet-runner --config <chemin> serve` démarre le service avec ce fichier.
