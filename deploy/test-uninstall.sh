#!/usr/bin/env bash
# Vérifie la désinstallation sans modifier le système.
set -euo pipefail

# shellcheck source=deploy/uninstall.sh
source "$(dirname "$(readlink -f "$0")")/uninstall.sh"

fail() { printf 'ÉCHEC : %s\n' "$*" >&2; exit 1; }
calls=()
stop_service() { calls+=("stop"); }
remove_service_unit() { calls+=("unit"); }
check_containers() { calls+=("check"); }
restrict_service_user() { calls+=("restrict"); }
remove_service_user() { calls+=("userdel"); }
rm() { calls+=("rm $*"); }

uninstall false
[[ ${calls[*]} == "stop unit rm -f -- /opt/yeet-runner/yeet-runner restrict" ]] \
    || fail "La désinstallation par défaut ne conserve pas les données"

calls=()
uninstall true
[[ ${calls[*]} == "stop check unit rm -rf -- /opt/yeet-runner /var/log/yeet-runner /var/lib/yeet-runner userdel" ]] \
    || fail "La purge ne vérifie pas les conteneurs ou ne supprime pas les données attendues"

(confirm_purge <<<"supprimer") || fail "La confirmation explicite doit être acceptée"
if (confirm_purge <<<"non"); then
    fail "Une confirmation incorrecte doit être refusée"
fi
if (confirm_purge </dev/null); then
    fail "Une confirmation absente doit être refusée"
fi

(
    # shellcheck source=deploy/uninstall.sh
    source "$(dirname "$(readlink -f "$0")")/uninstall.sh"
    docker() { printf 'container-id\n'; }
    if (check_containers); then
        fail "La purge doit refuser les conteneurs existants"
    fi
    docker() { return 1; }
    if (check_containers); then
        fail "La purge doit refuser une erreur Docker"
    fi
    docker() { return 0; }
    check_containers || fail "La vérification Docker sans conteneur doit réussir"

    calls=()
    id() {
        if [[ ${1-} == -nG ]]; then
            printf 'yeet-runner docker\n'
        fi
    }
    gpasswd() { calls+=("gpasswd $*"); }
    restrict_service_user
    [[ ${calls[*]} == "gpasswd -d yeet-runner docker" ]] \
        || fail "L'accès Docker de l'utilisateur conservé doit être retiré"
)

echo "OK : conservation par défaut et purge confirmée"
