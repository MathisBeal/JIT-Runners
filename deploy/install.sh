#!/usr/bin/env bash
# Installe ou met à jour yeet-runner en service systemd.
# À lancer en root depuis le dossier extrait de l'archive de release.
set -euo pipefail

readonly SERVICE=yeet-runner
readonly SERVICE_USER=yeet-runner
readonly PREFIX=/opt/yeet-runner
readonly LOG_DIR=/var/log/yeet-runner
readonly STATE_DIR=/var/lib/yeet-runner

info() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
warn() { printf '\033[1;33m==> Attention :\033[0m %s\n' "$*" >&2; }
die() { printf '\033[1;31m==> Erreur :\033[0m %s\n' "$*" >&2; exit 1; }

# Copie dans un fichier temporaire du même dossier puis renommage atomique :
# écrire directement sur le binaire du service en cours échouerait (« Text file busy »)
# et un arrêt en pleine copie laisserait un binaire tronqué.
replace_binary() {
    local src=$1 dest=$2 tmp
    tmp="$(dirname "$dest")/.$(basename "$dest").new"
    install -m 755 "$src" "$tmp"
    if [[ $EUID -eq 0 ]]; then chown root:root "$tmp"; fi
    mv -f "$tmp" "$dest"
}

main() {
    cd "$(dirname "$(readlink -f "$0")")"

    [[ $EUID -eq 0 ]] || die "ce script doit être lancé en root (sudo ./install.sh)"
    command -v systemctl >/dev/null || die "systemd est requis"
    command -v docker >/dev/null || die "Docker est requis : https://docs.docker.com/engine/install/"
    getent group docker >/dev/null || die "le groupe 'docker' est introuvable"
    for f in "$SERVICE" "$SERVICE.service" uninstall.sh docker-daemon.json config.example.toml; do
        [[ -f $f ]] || die "fichier '$f' manquant, lancez le script depuis l'archive extraite"
    done

    if ! id "$SERVICE_USER" >/dev/null 2>&1; then
        info "Création de l'utilisateur système $SERVICE_USER"
        useradd --system --user-group --home-dir "$PREFIX" --no-create-home \
            --shell /usr/sbin/nologin "$SERVICE_USER"
    fi
    # Accès au socket Docker (nécessaire aussi pour `verify` lancé via sudo -u).
    usermod -aG docker "$SERVICE_USER"

    was_active=false
    systemctl is-active --quiet "$SERVICE" && was_active=true

    info "Installation du binaire dans $PREFIX"
    install -d -o root -g root -m 755 "$PREFIX"
    replace_binary "$SERVICE" "$PREFIX/$SERVICE"
    install -o root -g root -m 755 uninstall.sh "$PREFIX/uninstall.sh"
    install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 750 "$LOG_DIR"
    install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 750 "$STATE_DIR"

    first_install=false
    if [[ ! -f $PREFIX/config.toml ]]; then
        first_install=true
        info "Création de $PREFIX/config.toml à partir du modèle"
        install -o "$SERVICE_USER" -g "$SERVICE_USER" -m 600 config.example.toml "$PREFIX/config.toml"
    else
        info "$PREFIX/config.toml existant conservé (voir config.example.toml pour les nouvelles options)"
    fi

    info "Installation du service systemd"
    install -o root -g root -m 644 "$SERVICE.service" "/etc/systemd/system/$SERVICE.service"
    systemctl daemon-reload

    if [[ ! -e /etc/docker/daemon.json ]]; then
        info "Installation de /etc/docker/daemon.json (rotation des logs des conteneurs)"
        install -o root -g root -m 644 docker-daemon.json /etc/docker/daemon.json
        warn "redémarrez Docker pour l'appliquer : systemctl restart docker"
    elif ! cmp -s docker-daemon.json /etc/docker/daemon.json; then
        warn "/etc/docker/daemon.json existe déjà et n'a pas été modifié ; fusionnez-y manuellement le contenu de docker-daemon.json si besoin"
    fi

    if $was_active; then
        info "Redémarrage du service"
        systemctl restart "$SERVICE"
        info "Mise à jour terminée : $("$PREFIX/$SERVICE" --version)"
        return 0
    fi

    info "Installation terminée : $("$PREFIX/$SERVICE" --version)"
    echo
    echo "Étapes suivantes :"
    if $first_install; then
        echo "  - Renseignez $PREFIX/config.toml (secret, App ID et Installation ID)"
    fi
    cat <<EOF
  - Copiez la clé privée de la GitHub App :
      install -o $SERVICE_USER -g $SERVICE_USER -m 600 private-key.pem $PREFIX/private-key.pem
  - Vérifiez la configuration :
      cd $PREFIX && sudo -u $SERVICE_USER ./$SERVICE verify
  - Démarrez le service :
      systemctl enable --now $SERVICE
EOF
}

# Permet de sourcer le script (tests) sans lancer l'installation.
if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    main "$@"
fi
