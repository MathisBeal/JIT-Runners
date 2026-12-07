#!/usr/bin/env bash
# Teste replace_binary (install.sh) dans un dossier temporaire, sans root ni systemd.
set -euo pipefail

# shellcheck source=deploy/install.sh
source "$(dirname "$(readlink -f "$0")")/install.sh"

work=$(mktemp -d)
pid=
cleanup() {
    [[ -n $pid ]] && kill "$pid" 2>/dev/null || true
    rm -rf "$work"
}
trap cleanup EXIT

fail() { printf 'ÉCHEC : %s\n' "$*" >&2; exit 1; }

# « Ancien » binaire : une copie de bash (pas un binaire multicall dépendant de son nom),
# maintenue en cours d'exécution comme le service. La lecture sur une FIFO ouverte en
# lecture-écriture bloque sans créer de processus enfant.
cp "$(type -P bash)" "$work/bin"
mkfifo "$work/fifo"
# shellcheck disable=SC2016 # $1 est développé par le bash lancé, pas ici.
"$work/bin" -c 'read -r -t 60 _ <>"$1"' _ "$work/fifo" &
pid=$!
sleep 0.2
kill -0 "$pid" 2>/dev/null || fail "précondition : l'ancien binaire ne tourne pas"

# « Nouveau » binaire.
printf '#!/bin/sh\nexit 0\n' >"$work/new"
chmod 755 "$work/new"

# Écrire directement sur un exécutable actif échoue : c'est le cas que l'on évite.
if cp "$work/new" "$work/bin" 2>/dev/null; then
    fail "précondition : l'écriture directe aurait dû échouer (Text file busy)"
fi

replace_binary "$work/new" "$work/bin"

cmp -s "$work/new" "$work/bin" || fail "le binaire n'a pas été remplacé"
[[ -x $work/bin ]] || fail "le binaire n'est pas exécutable"
[[ ! -e $work/.bin.new ]] || fail "le fichier temporaire n'a pas été renommé"
kill -0 "$pid" 2>/dev/null || fail "l'ancien processus aurait dû continuer à tourner"
"$work/bin" || fail "le nouveau binaire ne s'exécute pas"

echo "OK : remplacement atomique d'un binaire en cours d'exécution"
