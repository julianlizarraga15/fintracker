#!/usr/bin/env bash
set -euo pipefail
umask 077

if [[ $# != 2 ]]; then
    echo "Usage: $0 BACKUP.tar.gz.age SSH_TARGET" >&2
    exit 2
fi

identity=${FINTRACKER_IDENTITY:-$HOME/.config/fintracker-backup/identity.age}
remote=(ssh -T -o BatchMode=yes -o StrictHostKeyChecking=yes -- "$2")
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT

# Finish authentication and check the gzip trailer before sending any plaintext.
age -d -i "$identity" -o "$tmp/data.tar.gz" -- "$1"
gzip -t "$tmp/data.tar.gz"

extract=$(cat <<'PY'
import hashlib
import json
from pathlib import Path
import sys
import tarfile

root = Path("/restore")
data = root / "data"
if any(data.iterdir()):
    sys.exit("Restore volume must be empty")

manifest = None
seen = set()
with tarfile.open(fileobj=sys.stdin.buffer, mode="r|gz") as archive:
    for member in archive:
        name = member.name
        if not member.isfile() or name in seen:
            sys.exit("Unexpected member type or duplicate file")
        seen.add(name)
        if name == "manifest.json":
            manifest = json.load(archive.extractfile(member))
            continue
        path = Path(name)
        if not name.startswith("data/") or ".." in path.parts or str(path) != name:
            sys.exit("Unsafe archive path")
        member.mode = 0o600
        archive.extract(member, path=root, filter="data")

actual = {}
for path in data.rglob("*"):
    if path.is_file():
        with path.open("rb") as stream:
            actual[path.relative_to(root).as_posix()] = hashlib.file_digest(stream, "sha256").hexdigest()
if not actual or actual != manifest:
    sys.exit("File list or SHA-256 mismatch")
print(f"Verified {len(actual)} files", file=sys.stderr)
PY
)

volume="fintracker-restore-$(cat /proc/sys/kernel/random/uuid)"
"${remote[@]}" "sudo -n docker volume create $volume" </dev/null >/dev/null
if ! "${remote[@]}" "sudo -n docker run --rm -i --network none --read-only \
    --mount type=volume,src=$volume,dst=/restore/data,volume-nocopy \
    fintracker-homelab-backend python -c '$extract'" <"$tmp/data.tar.gz"; then
    echo "Restore failed, removing $volume" >&2
    "${remote[@]}" "sudo -n docker volume rm $volume" </dev/null >/dev/null
    exit 1
fi
echo "$volume"
