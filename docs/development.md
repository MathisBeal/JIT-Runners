# Développement et releases

[Retour au README](../README.md)

## Développer

Le projet utilise Rust et Cargo. Depuis la racine du dépôt :

```sh
cargo fmt --check
cargo clippy --all-targets --locked -- -D warnings
cargo test --locked
shellcheck deploy/install.sh deploy/test-install.sh deploy/uninstall.sh deploy/test-uninstall.sh
./deploy/test-install.sh
./deploy/test-uninstall.sh
cargo run -- serve --config config.toml
```

La [CI](https://github.com/MathisBeal/YEET-Runner/blob/main/.github/workflows/ci.yml) exécute
les mêmes vérifications. `verify` et `serve` ont besoin d'une configuration locale ; ne commitez
ni cette configuration ni la clé privée.
Le [workflow de démonstration](https://github.com/MathisBeal/YEET-Runner/blob/main/.github/workflows/test-yeet.yml)
peut être lancé manuellement sur un dépôt où le profil `yeet` est disponible.

## Branches et commits

- `develop` est la branche d'intégration. Fusionnez les branches de travail (`feat/…`, `fix/…`)
  par PR, de préférence en squash avec un titre au format Conventional Commits.
- `main` est la branche de release. Fusionnez les PR `develop` → `main` avec un merge commit,
  sans squash, pour préserver les commits analysés par release-please.
- Après une release, réintégrez `main` dans `develop` pour récupérer le commit de version et le
  changelog.

Les commits arrivant sur `main` suivent [Conventional Commits](https://www.conventionalcommits.org/fr/) :
`fix:` produit une version corrective, `feat:` une version mineure, et `feat!:` ou un pied
`BREAKING CHANGE:` signale une rupture (mineure en `0.x`, majeure ensuite). En squash, le titre
de la PR devient le commit pris en compte.

## Publication

[release-please](https://github.com/googleapis/release-please) maintient automatiquement une PR de
release sur `main` avec la version et le changelog. Ne modifiez pas manuellement la version de
`Cargo.toml` ni `CHANGELOG.md` pour préparer une release.

Après fusion de la PR, le [workflow Release](https://github.com/MathisBeal/YEET-Runner/blob/main/.github/workflows/release.yml)
crée un tag et une release brouillon, teste et compile ce tag sur Ubuntu 22.04, construit l'archive
Linux x86_64 et sa somme SHA-256, puis les transfère avant de publier la release.

En cas d'échec, la release reste en brouillon. Relancez le job `build` du workflow en échec ou,
si nécessaire, lancez manuellement **Release** depuis `main` en indiquant le tag du brouillon.
La reprise refuse une release déjà publiée.

Dans les paramètres GitHub du dépôt, sous **Actions → General → Workflow permissions**, activez
**Read and write permissions** et **Allow GitHub Actions to create and approve pull requests**.
Facultativement, définissez le secret `RELEASE_PLEASE_TOKEN` avec un PAT fine-grained autorisé à
écrire **Contents** et **Pull requests** sur le dépôt : sinon les PR créées par `GITHUB_TOKEN` ne
déclenchent pas la CI.
