#!/usr/bin/python3
"""Create a consistent encrypted backup from the HP's read-only volume."""
import base64
import hashlib
import io
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
from datetime import datetime, timezone

import boto3

DATA = Path("/var/lib/docker/volumes/fintracker-homelab_data/_data")
CONFIG = Path("/home/chulien/.config/fintracker-homelab/runtime.env")
RECIPIENT = Path("/etc/fintracker-backup/recipient")
BUCKET = "fintracker-snapshots"
PREFIX = "homelab/backups"
PUBLIC_SETTINGS = {
    "ACCOUNT_EMAIL", "DEMO_AUTH_USERNAME", "ENABLE_IOL", "ENABLE_PPI",
    "ENABLE_BINANCE", "ENABLE_ETHEREUM", "ENABLE_EXODUS", "ENABLE_METAMASK_BTC",
    "ETHEREUM_TOKEN_CONTRACTS", "ETHEREUM_WALLET_ADDRESSES",
    "EXODUS_ETH_ADDRESSES", "EXODUS_BTC_ADDRESSES", "METAMASK_BTC_ADDRESSES",
}


def inventory():
    if (DATA / "job_runs/valuations/.running.lock").exists():
        raise RuntimeError("Valuation in progress")
    files = {}
    for path in sorted(DATA.rglob("*")):
        if path.is_symlink() or path.name == ".env":
            raise RuntimeError("Unexpected entry in volume")
        if path.is_dir():
            continue
        if not path.is_file():
            raise RuntimeError("Unsupported file type")
        with path.open("rb") as stream:
            files["data/" + str(path.relative_to(DATA))] = hashlib.file_digest(stream, "sha256").hexdigest()
    required = {"data/manual/crypto_holdings.json", "data/manual/santander_holdings.json",
                "data/job_runs/valuations/latest.json"}
    if not required.issubset(files) or not any(k.startswith("data/positions/valuations/") for k in files):
        raise RuntimeError("Incomplete data volume")
    return files


def capture(path):
    files = inventory()
    with tarfile.open(path, "w:gz") as archive:
        for name, digest in files.items():
            source = DATA / name.removeprefix("data/")
            content = source.read_bytes()
            if hashlib.sha256(content).hexdigest() != digest:
                raise RuntimeError("File changed while archiving")
            if name.endswith(".json"):
                json.loads(content)
            archive.addfile(archive.gettarinfo(str(source), name), io.BytesIO(content))
        manifest = json.dumps(files, sort_keys=True).encode()
        info = tarfile.TarInfo("manifest.json")
        info.size = len(manifest)
        archive.addfile(info, io.BytesIO(manifest))
    if inventory() != files:
        raise RuntimeError("Volume changed during backup")
    print(f"Captured {len(files)} files")


def encrypt(source):
    target = source.with_suffix(source.suffix + ".age")
    subprocess.run(["age", "-R", RECIPIENT, "-o", target, source], check=True)
    return target


def upload(client, path, key):
    with path.open("rb") as stream:
        checksum = base64.b64encode(hashlib.file_digest(stream, "sha256").digest()).decode()
        stream.seek(0)
        client.put_object(Bucket=BUCKET, Key=key, Body=stream, ChecksumSHA256=checksum)
    print(f"Stored {key}")


def main():
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%S%fZ")
    month = now.strftime("%Y-%m")
    marker = Path(os.environ["STATE_DIRECTORY"]) / "last-month"
    client = boto3.Session(profile_name="fintracker-homelab").client("s3", region_name="us-east-1")
    with tempfile.TemporaryDirectory() as directory:
        archive = Path(directory) / "data.tar.gz"
        capture(archive)
        settings = Path(directory) / "settings"
        lines = [line for line in CONFIG.read_text().splitlines()
                 if line.partition("=")[0] in PUBLIC_SETTINGS]
        if {line.partition("=")[0] for line in lines} != PUBLIC_SETTINGS:
            raise RuntimeError("Missing runtime settings")
        settings.write_text("\n".join(lines) + "\n")
        data_file = encrypt(archive)
        config_file = encrypt(settings)
        periods = ["daily"]
        if not marker.exists() or marker.read_text() != month:
            periods.append("monthly")
        for period in periods:
            prefix = f"{PREFIX}/{period}/{stamp}"
            # The data object marks a complete pair.
            upload(client, config_file, prefix + "/settings.age")
            upload(client, data_file, prefix + "/data.tar.gz.age")
            if period == "monthly":
                marker.write_text(month)


if __name__ == "__main__":
    main()
