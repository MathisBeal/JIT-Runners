# Configuration

[Retour au README](../README.md)

YEET Runner lit `config.toml` dans le répertoire courant, sauf si `--config <chemin>` est fourni.
Le modèle est disponible dans [`config.example.toml`](../config.example.toml). Le secret du webhook
se trouve dans ce fichier : ne le commitez pas et limitez son accès (`chmod 600`). La clé privée
de la GitHub App est un fichier PEM séparé.

Au moins un profil est obligatoire. `yeet-runner verify` et `yeet-runner serve` refusent une
configuration invalide, notamment les champs inconnus, les collisions de labels ou d'images,
les tailles tmpfs invalides et les expressions cron invalides.

## Options

| Clé TOML | Défaut | Description |
|---|---|---|
| `github.webhook_secret` | Obligatoire | Secret du webhook GitHub |
| `github.app_id` | Obligatoire | App ID ou Client ID, chaîne de caractères |
| `github.installation_id` | Obligatoire | ID de l'installation GitHub App |
| `github.private_key_path` | `/opt/yeet-runner/private-key.pem` | Clé privée PEM |
| `github.api_url` | `https://api.github.com` | URL de l'API GitHub |
| `server.bind_addr` | `127.0.0.1:8000` | Adresse d'écoute |
| `queue.database_path` | `/var/lib/yeet-runner/jobs.sqlite3` | Base SQLite persistante |
| `queue.reconcile_minutes` | `5` | Intervalle de réconciliation GitHub |
| `runners.max_concurrent` | `2` | Nombre maximal global de runners simultanés |
| `runners.group_id` | `1` | Groupe GitHub des runners |
| `runners.memory_mb` | `4096` | Limite mémoire par runner, en Mio |
| `runners.work_tmpfs_size` | `2G` | Taille du tmpfs de travail ; `"0"` le désactive |
| `runners.timeout_minutes` | `360` | Durée de vie maximale d'un runner |
| `profiles.<label>.image` | Obligatoire | Image Docker du profil |
| `profiles.<label>.aliases` | `[]` | Labels supplémentaires du profil |
| `profiles.<label>.refresh_cron` | Désactivé | Planification du pull, en UTC |
| `profiles.<label>.max_concurrent` | Limite globale | Limite de runners simultanés pour ce profil |
| `profiles.<label>.memory_mb` | Limite globale | Limite mémoire par runner de ce profil, en Mio |
| `profiles.<label>.work_tmpfs_size` | Taille globale | Taille du tmpfs pour ce profil ; `"0"` le désactive |
| `profiles.<label>.exclusive` | `false` | N'exécute ce profil qu'en l'absence de tout autre runner géré |
| `logs.directory` | `/var/log/yeet-runner` | Répertoire des logs |
| `logs.retention_days` | `7` | Rétention des fichiers de logs, en jours |
| `logs.level` | `info` | Filtre [`EnvFilter`](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html) |

## Profils et labels

```toml
[profiles.yeet]
image = "ghcr.io/actions/actions-runner:latest"
aliases = ["yeet-prod"]
refresh_cron = "0 3 * * *"

[profiles.yeet-rust]
image = "ghcr.io/example/runner-rust:stable"
max_concurrent = 1
memory_mb = 8192
work_tmpfs_size = "0"

# [profiles.yeet-heavy]
# image = "ghcr.io/example/runner-heavy:stable"
# exclusive = true
```

Le workflow choisit exactement un profil : `runs-on: [self-hosted, linux, yeet-rust]` sélectionne
`yeet-rust`, tandis que `runs-on: [self-hosted, linux, yeet-prod]` sélectionne `yeet` par son alias.
Les noms et alias sont comparés sans tenir compte de la casse et doivent être uniques entre profils.
`self-hosted` et `linux` sont réservés ; un profil accepte jusqu'à 97 alias.

Un job sans profil connu ou qui demande plusieurs profils est ignoré. Tous ses autres labels
doivent être `self-hosted`, `linux` ou déclarés comme nom ou alias du profil. Ainsi, `[yeet, gpu]`
est ignoré avec un avertissement si `gpu` n'est pas un alias de `yeet`. Déclarez aussi explicitement
les labels d'architecture utilisés, comme `x64`, et uniquement les capacités réellement disponibles.
Ne demandez pas seulement `self-hosted` et `linux` : GitHub pourrait choisir un autre runner
compatible, et un job sans profil pourrait être attribué à un runner YEET déjà disponible. Un
runner JIT n'est pas réservé au job qui a déclenché sa création : GitHub attribue les jobs selon
leurs labels. Réservez les noms et alias de profils aux runners que vous souhaitez utiliser.

Deux profils ne peuvent pas utiliser la même référence d'image ; utilisez des alias pour partager
un profil. Les références Docker Hub équivalentes, comme `ubuntu`, `ubuntu:latest` et
`docker.io/library/ubuntu:latest`, sont considérées identiques. Deux tags distincts restent autorisés,
même s'ils pointent actuellement vers la même image.

## Ressources et exclusivité

Les limites par profil sont facultatives et remplacent les valeurs globales correspondantes.
La limite globale continue de s'appliquer à l'ensemble des profils : avec une limite globale de 3
et `max_concurrent = 1` pour `yeet-rust`, un seul des trois runners peut utiliser ce profil. Les
alias partagent la limite de leur profil.

Un profil `exclusive = true` ne lance qu'un runner et aucun autre runner géré par ce service ne
peut tourner simultanément. Lorsqu'un job exclusif attend, les nouveaux runners patientent jusqu'à
la fin des runners actifs. Les runners repris au redémarrage comptent aussi dans les limites ;
si leur profil ne peut pas être identifié, ils sont considérés comme exclusifs. Une suppression
de conteneur échouée est retentée et conserve sa place. L'exclusivité ne s'applique pas aux autres
services ou conteneurs Docker et suppose une seule instance de YEET Runner.

La limite mémoire Docker est stricte mais ne réserve pas de RAM. Dimensionnez l'hôte pour les
runners susceptibles de tourner ensemble, leurs tmpfs et le système.

### Dossier de travail

Par défaut, `/home/runner/_work` est monté en tmpfs : il utilise de la mémoire, comptée dans la
limite du conteneur en plus de celle de ses processus. Pour utiliser le stockage Docker à la place :

```toml
[runners]
work_tmpfs_size = "0"
```

Une taille non nulle est un entier d'octets, éventuellement suivi de `K`, `M` ou `G` (par exemple
`"2G"`), ou un pourcentage entier de 1 à 100 (par exemple `"25%"`). Linux calcule le pourcentage
sur la mémoire physique de l'hôte ; la limite mémoire du conteneur reste applicable.

Sans tmpfs, le dossier utilise la couche inscriptible du conteneur, sauf si l'image ou Docker y
prévoit un autre montage. Cette couche disparaît avec le conteneur. Prévoyez suffisamment d'espace
disque pour les builds simultanés, les images et les logs.

## Images et rafraîchissement

Chaque image doit pouvoir exécuter `./run.sh --jitconfig …` depuis son répertoire de travail et
utiliser `/home/runner/_work`. Les images absentes sont téléchargées au démarrage ; les images
présentes ne sont pas actualisées automatiquement à ce moment-là. L'authentification aux registres
privés n'est pas encore prise en charge.

`refresh_cron` est facultatif : sans lui, aucun rafraîchissement automatique n'est tenté. Il utilise
cinq champs (`minute heure jour mois jour-de-semaine`) en UTC : `0 3 * * *` signifie 03:00 chaque
jour. Le service attend la fin des runners utilisant l'image avant le pull et bloque les nouveaux
jobs utilisant cette référence pendant l'opération. Si un autre tag pointe vers le même ID d'image,
ses runners actifs sont aussi attendus ; les jobs utilisant d'autres images peuvent continuer.

Les anciennes images ne sont pas automatiquement supprimées. En cas d'échec, le prochain essai
a lieu à l'occurrence suivante ; celles manquées pendant un arrêt ou une exécution précédente ne
sont pas rattrapées.
