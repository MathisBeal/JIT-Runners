# Exploitation

[Retour au README](../README.md) · [Configuration](configuration.md)

## Service et logs

```sh
sudo systemctl status yeet-runner
journalctl -u yeet-runner -f
sudo systemctl restart yeet-runner
```

Le service écrit sur la console et dans `/var/log/yeet-runner/yeet-runner.AAAA-MM-JJ.log`.
La rétention par défaut est de 7 jours ; les fichiers éligibles sont purgés au démarrage puis
toutes les heures selon leur dernière écriture. Une interruption ou une erreur peut retarder la
purge. Configurez `logs.directory`, `logs.retention_days` et `logs.level` si nécessaire ; `verify`
écrit uniquement dans la console.

Les logs des conteneurs Docker sont distincts. L'installateur fournit un fichier de configuration
Docker pour leur rotation : si `/etc/docker/daemon.json` existe déjà, il ne le modifie pas.
Fusionnez les réglages nécessaires manuellement. Si le fichier est créé ou modifié, un
redémarrage de Docker est nécessaire pour les appliquer et peut interrompre des conteneurs.

L'unité systemd utilise `ProtectSystem=strict` et autorise notamment l'écriture dans
`/var/log/yeet-runner` et `/var/lib/yeet-runner`. Si vous choisissez d'autres chemins de logs ou
de base SQLite, adaptez les droits et les protections du service systemd.

## Sondes

```sh
curl -fsS http://127.0.0.1:8000/healthz
curl -sS -i http://127.0.0.1:8000/readyz
```

- `/healthz` répond `ok` si le serveur HTTP répond. Il ne teste pas ses dépendances.
- `/readyz` renvoie un JSON et le code HTTP `200` si SQLite, le dispatcher et la dernière
  réconciliation GitHub sont sains ; sinon il renvoie `503`. Les champs indiquent `ok`, `error`,
  `unknown` ou `stale` selon le contrôle.

SQLite est vérifié toutes les 30 secondes ; son état devient périmé après 90 secondes.
L'état GitHub devient périmé après deux intervalles de réconciliation plus une minute.
Au démarrage, la sonde peut donc être dégradée jusqu'aux premières vérifications.
Ces sondes ne sont pas authentifiées : gardez-les sur le réseau local ou protégez leur accès.
Elles ne garantissent pas qu'un nouveau runner pourra être créé ni qu'une image sera utilisable.
Une sonde dégradée ne bloque pas les webhooks et ne doit pas à elle seule déclencher des
redémarrages en boucle pendant une panne GitHub.

## File et réconciliation

La file SQLite est par défaut dans `/var/lib/yeet-runner/jobs.sqlite3`. Placez la base et son
verrou sur un système de fichiers local fiable. Elle conserve les jobs,
leur état et les opérations de nettoyage à reprendre. Un verrou local empêche deux instances
d'utiliser la même base. Les jobs terminés sont conservés au moins 30 jours pour la déduplication,
et plus longtemps si un nettoyage est encore en attente.

La réconciliation recherche les jobs en attente dans les dépôts accessibles à l'App toutes les
5 minutes par défaut. Elle récupère notamment les webhooks manqués et consomme des requêtes API ;
surveillez les quotas GitHub et augmentez `queue.reconcile_minutes` si nécessaire. Surveillez aussi
les logs, l'espace disque et la charge SQLite lorsque le nombre de jobs augmente.

Après une réponse perdue lors d'une création distante, le service recherche et nettoie les objets
concernés avant de réessayer. Il attend au moins 120 secondes avant de conclure à leur absence et
utilise un nouveau nom de runner à chaque tentative. Les objets apparus tardivement sont recherchés
toutes les 5 minutes pendant une heure, puis toutes les heures jusqu'à 24 heures, puis tous les
jours pendant au moins 30 jours. La surveillance continue si un objet est encore présent ou si
GitHub est inaccessible ; les runners hors ligne sont désenregistrés et les conteneurs retrouvés
sont supervisés. Cela réduit le risque de doublons sans l'éliminer absolument. Surveillez les
avertissements de création incertaine et les runners ou conteneurs orphelins.

Sauvegardez régulièrement la base et la configuration en protégeant les secrets. Pour une copie
simple et cohérente, arrêtez le service et sauvegardez le répertoire de données complet, y compris
les éventuels fichiers SQLite auxiliaires, avant de le redémarrer. Les runners en cours continuent
de tourner pendant cet arrêt et sont repris au démarrage.

Les nouveaux conteneurs conservent leur échéance et l'identifiant du runner GitHub : après un
redémarrage, leur timeout restant est respecté et le runner est désenregistré si nécessaire.
Pour les anciens conteneurs sans ces informations, le timeout repart au redémarrage et le
désenregistrement automatique n'est pas possible ; un avertissement est émis.

## Mise à jour

Téléchargez et vérifiez la nouvelle archive comme indiqué dans le [README](../README.md), puis
relancez son `install.sh`. Le binaire et l'unité systemd sont remplacés ; `config.toml` et la clé
privée sont conservés. Si le service tournait, il est redémarré et reprend les runners en cours.
Consultez le [changelog](../CHANGELOG.md) et le nouveau `config.example.toml` pour les changements
et options supplémentaires. Le script ne remplace pas un `daemon.json` Docker existant.

## Désinstallation

Après avoir terminé les jobs et sauvegardé ce que vous souhaitez conserver :

```sh
sudo /opt/yeet-runner/uninstall.sh
```

Le script arrête et retire le service et le binaire, mais conserve la configuration, la clé,
les logs, la base et l'utilisateur. Il retire ce dernier du groupe `docker` ; une réinstallation
restaure son accès. Le script reste disponible dans `/opt/yeet-runner`.

Pour supprimer aussi ces données et l'utilisateur :

```sh
sudo /opt/yeet-runner/uninstall.sh --purge
```

Cette opération demande de saisir `supprimer` et efface définitivement `/opt/yeet-runner`,
`/var/log/yeet-runner` et `/var/lib/yeet-runner`, dont la base et l'historique de déduplication.
Elle exige l'accès à Docker et refuse de continuer si des conteneurs YEET Runner existent encore.
Si cette vérification échoue, le service reste installé mais est arrêté et désactivé : utilisez
`sudo systemctl enable --now yeet-runner` si nécessaire, puis terminez le nettoyage avant de
réessayer.

Les conteneurs, images et la configuration Docker ne sont jamais supprimés par le script. Vérifiez
aussi les runners GitHub et les nettoyages en attente. Les chemins personnalisés situés hors des
trois répertoires supprimés sont conservés : sauvegardez ou supprimez-les séparément selon vos besoins.
