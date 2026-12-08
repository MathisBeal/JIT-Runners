# Changelog

Toutes les évolutions notables de ce projet sont documentées dans ce fichier.

Ce fichier est généré automatiquement par [release-please](https://github.com/googleapis/release-please)
à partir des messages de commit au format [Conventional Commits](https://www.conventionalcommits.org/fr/).
Le projet suit le [versionnage sémantique](https://semver.org/lang/fr/).

## [0.3.0](https://github.com/MathisBeal/YEET-Runner/compare/v0.2.0...v0.3.0) (2026-12-08)


### Nouveautés

* add profile resource limits and exclusive execution options ([3b87f41](https://github.com/MathisBeal/YEET-Runner/commit/3b87f4175fba150a233448b55f4754554d05f8fe))
* add support for profile aliases and image refresh scheduling ([ce6eab9](https://github.com/MathisBeal/YEET-Runner/commit/ce6eab9538aa4ea1f365b28a0f00c0f15178078e))
* change config file language to toml to replace previous `.env` ([b3afb37](https://github.com/MathisBeal/YEET-Runner/commit/b3afb376642b8db934183ff7617c6587d3b82863))
* disable tmpfs by setting work_tmpfs_size to "0" in configuration ([5946546](https://github.com/MathisBeal/YEET-Runner/commit/5946546a24d5accaf0f80ba627918166dbfaf5da))
* enhance health checks and add uncertain attempts management ([9412468](https://github.com/MathisBeal/YEET-Runner/commit/9412468cb8e56f56b4c220f4059ed0233de278df))
* integrate job queueing and reconciliation with GitHub ([ea9856b](https://github.com/MathisBeal/YEET-Runner/commit/ea9856b35f1a8bcf30f330e8095a26da590584f4))
* log authenticated ping webhook events ([c78e22d](https://github.com/MathisBeal/YEET-Runner/commit/c78e22d1b976cdbff53431c34788922232c81942))
* multi image mode ([855d645](https://github.com/MathisBeal/YEET-Runner/commit/855d645ae4b0966483d7b5dbd689899bbb7056f0))


### Corrections

* update LOG_DIR path in .env.example ([42425d5](https://github.com/MathisBeal/YEET-Runner/commit/42425d5a9f902e5d5a7c3bc903c9fd5250139662))


### Refactorisation

* rename project from "gh-jit-orchestrator" to "yeet-runner" ([3438d30](https://github.com/MathisBeal/YEET-Runner/commit/3438d30e752e80f9f2cec5da537c3214257ead79))

## [0.2.0](https://github.com/MathisBeal/YEET-Runner/compare/v0.1.0...v0.2.0) (2026-12-07)


### Nouveautés

* rewrite orchestrator in rust ([d959ff4](https://github.com/MathisBeal/YEET-Runner/commit/d959ff4bfec22aeb81bd923f8a0d42037a256a0f))

## 0.1.0

### Nouveautés

* Première version : orchestrateur de runners GitHub Actions JIT éphémères dans Docker.
