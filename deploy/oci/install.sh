#!/usr/bin/env bash
set -euo pipefail

REPO_URL="${REPO_URL:-https://github.com/Suchitra-Siddharthan/tomato-live-backend.git}"
APP_DIR="/opt/tomato-live"

if [[ "$(id -u)" -ne 0 ]]; then
  echo "Run this script with sudo: sudo bash deploy/oci/install.sh" >&2
  exit 1
fi

apt-get update
apt-get install -y python3 nginx certbot python3-certbot-nginx sqlite3 git openssl ufw

if ! id tomato-live >/dev/null 2>&1; then
  useradd --system --home-dir /var/lib/tomato-live --shell /usr/sbin/nologin tomato-live
fi
install -d -o root -g tomato-live -m 0750 "$APP_DIR"
install -d -o root -g root -m 0700 /etc/tomato-live

if [[ -d "$APP_DIR/.git" ]]; then
  git -C "$APP_DIR" fetch origin
  git -C "$APP_DIR" checkout main
  git -C "$APP_DIR" pull --ff-only origin main
else
  git clone --branch main --depth 1 "$REPO_URL" "$APP_DIR"
fi
chown -R root:tomato-live "$APP_DIR"
find "$APP_DIR" -type d -exec chmod 0750 {} \;
find "$APP_DIR" -type f -exec chmod 0640 {} \;

install -o root -g root -m 0644 "$APP_DIR/deploy/oci/tomato-live.service" /etc/systemd/system/tomato-live.service
install -o root -g root -m 0644 "$APP_DIR/deploy/oci/nginx-tomato-live.conf" /etc/nginx/sites-available/tomato-live
ln -sfn /etc/nginx/sites-available/tomato-live /etc/nginx/sites-enabled/tomato-live
rm -f /etc/nginx/sites-enabled/default

if [[ ! -e /etc/tomato-live/tomato-live.env ]]; then
  jwt_secret="$(openssl rand -hex 32)"
  cat > /etc/tomato-live/tomato-live.env <<EOF
HOST=127.0.0.1
PORT=8000
TOMATO_DB=/var/lib/tomato-live/tomato.sqlite3
JWT_SECRET=${jwt_secret}
WEBHOOK_SECRET=whsec_aiopen_r2_test
ENABLE_EVAL_ACTORS=true
RATE_LIMIT_PER_MINUTE=120
CORS_ORIGIN=
EOF
  chown root:root /etc/tomato-live/tomato-live.env
  chmod 0600 /etc/tomato-live/tomato-live.env
fi

nginx -t
systemctl daemon-reload
systemctl enable --now tomato-live
systemctl enable --now nginx
ufw allow OpenSSH
ufw allow 'Nginx Full'
ufw --force enable

echo "Tomato Live is listening locally on 127.0.0.1:8000. Configure DNS and OCI ingress, then run:"
echo "  sudo certbot --nginx -d api.example.com"
