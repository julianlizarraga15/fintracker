#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
command -v age >/dev/null
python3 -I -c 'import boto3'
test -s /etc/fintracker-backup/recipient
test "$(docker volume inspect fintracker-homelab_data --format '{{.Mountpoint}}')" = /var/lib/docker/volumes/fintracker-homelab_data/_data
install -Dm644 backup.py /usr/local/lib/fintracker-backup/backup.py
install -m644 fintracker-backup.{service,timer,path} /etc/systemd/system/
systemctl daemon-reload
systemctl start fintracker-backup.service
systemctl enable --now fintracker-backup.timer fintracker-backup.path
