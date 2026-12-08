#!/usr/bin/env bash
# Désinstalle YEET Runner ; les données sont conservées sauf avec --purge.
set -euo pipefail

info() { printf '==> %s\n' "$*"; }
warn() { printf '==> Attention : %s\n' "$*" >&2; }
die() { printf '==> Erreur : %s\n' "$*" >&2; exit 1; }

usage() {
    cat <<'EOF'
Usage : sudo ./uninstall.sh [--purge]

Sans option, conserve la configuration, la clé privée, les logs et la base SQLite.
--purge supprime également les répertoires par défaut après confirmation.
Les chemins hors des répertoires par défaut et les ressources Docker sont conservés.
EOF
}

stop_service() {
    if [[ -f /etc/systemd/system/yeet-runner.service ]]; then
        systemctl disable --now yeet-runner
    else
        warn "Unité systemd absente : vérifiez qu'aucune autre unité YEET Runner ne fonctionne"
    fi
}

remove_service_unit() {
    if [[ -f /etc/systemd/system/yeet-runner.service ]]; then
        rm -f -- /etc/systemd/system/yeet-runner.service
        systemctl daemon-reload
    fi
}

check_containers() {
    command -v docker >/dev/null || die "Docker est requis pour vérifier les conteneurs avant la purge"
    local containers
    containers=$(docker ps -aq --filter label=io.github.yeet-runner.managed) \
        || die "Impossible de vérifier les conteneurs Docker ; la purge est annulée"
    if [[ -n $containers ]]; then
        die "Des conteneurs YEET Runner existent encore ; nettoyez-les avant la purge"
    fi
}

restrict_service_user() {
    if id yeet-runner >/dev/null 2>&1; then
        local groups
        groups=$(id -nG yeet-runner)
        if [[ " $groups " == *" docker "* ]]; then
            gpasswd -d yeet-runner docker
        fi
    fi
}

remove_service_user() {
    if id yeet-runner >/dev/null 2>&1; then
        userdel yeet-runner
    fi
}

uninstall() {
    local purge=$1
    stop_service

    if [[ $purge == true ]]; then
        check_containers
        remove_service_unit
        rm -rf -- /opt/yeet-runner /var/log/yeet-runner /var/lib/yeet-runner
        remove_service_user
        info "Répertoires par défaut et utilisateur supprimés"
    else
        remove_service_unit
        rm -f -- /opt/yeet-runner/yeet-runner
        restrict_service_user
        info "Configuration, clé, logs, base et utilisateur conservés"
        info "L'utilisateur conservé n'appartient plus au groupe docker"
    fi
    warn "Les conteneurs, images et la configuration Docker ne sont pas supprimés"
    warn "Les chemins situés en dehors des répertoires par défaut ne sont pas supprimés"
    warn "Vérifiez aussi les runners GitHub et opérations de nettoyage éventuellement en attente"
}

confirm_purge() {
    local answer
    warn "La purge supprimera définitivement /opt/yeet-runner, /var/log/yeet-runner et /var/lib/yeet-runner"
    warn "La configuration, la clé privée, les logs, la file et son historique seront perdus"
    read -r -p "Tapez supprimer pour confirmer : " answer || die "Confirmation absente ; aucune modification"
    [[ $answer == supprimer ]] || die "Confirmation incorrecte ; aucune modification"
}

main() {
    local purge=false
    [[ $# -le 1 ]] || die "Une seule option est acceptée"
    case ${1-} in
        "") ;;
        --purge) purge=true ;;
        -h|--help) usage; return ;;
        *) usage >&2; die "Option inconnue : $1" ;;
    esac
    [[ $EUID -eq 0 ]] || die "Ce script doit être lancé en root"
    command -v systemctl >/dev/null || die "systemd est requis"

    if [[ $purge == true ]]; then
        confirm_purge
    fi

    uninstall "$purge"
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    main "$@"
fi
