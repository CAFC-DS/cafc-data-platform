"""Reep release discovery and checksum-verified download."""
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path

import requests

BASE_URL = "https://data.reep.football/"
LATEST_URL = BASE_URL + "releases/latest.json"
TIMEOUT_SECONDS = 300
CHUNK_BYTES = 1024 * 1024


class ChecksumError(Exception):
    """A fetched file does not match the sha256 / size the manifest declares."""


@dataclass
class FileRef:
    name: str
    key: str
    sha256: str
    bytes: int


@dataclass
class Release:
    stamp: str
    generated_at: str
    manifest_sha256: str
    files: dict[str, FileRef]


def _get_bytes(session: requests.Session, url: str) -> bytes:
    resp = session.get(url, timeout=TIMEOUT_SECONDS)
    resp.raise_for_status()
    return resp.content


def fetch_release(session: requests.Session) -> Release:
    """Resolve latest.json to the current release.json and parse it."""
    latest = json.loads(_get_bytes(session, LATEST_URL))
    pointer = latest["release"]
    body = _get_bytes(session, BASE_URL + pointer["key"])
    manifest_sha256 = hashlib.sha256(body).hexdigest()
    if manifest_sha256 != pointer["sha256"]:
        raise ChecksumError(
            f"release.json sha256 {manifest_sha256} != latest.json {pointer['sha256']}"
        )
    doc = json.loads(body)
    files = {
        name: FileRef(name=name, key=f["key"], sha256=f["sha256"], bytes=f["bytes"])
        for name, f in doc["files"].items()
    }
    return Release(
        stamp=doc["stamp"],
        generated_at=doc["generated_at"],
        manifest_sha256=manifest_sha256,
        files=files,
    )


def download(
    release: Release, names: list[str], dest: Path, session: requests.Session
) -> dict[str, Path]:
    """Stream each named file to dest/<name>, verifying sha256 and byte size."""
    dest.mkdir(parents=True, exist_ok=True)
    out: dict[str, Path] = {}
    for name in names:
        ref = release.files[name]
        path = dest / name
        digest = hashlib.sha256()
        size = 0
        resp = session.get(BASE_URL + ref.key, stream=True, timeout=TIMEOUT_SECONDS)
        resp.raise_for_status()
        with open(path, "wb") as fh:
            for chunk in resp.iter_content(chunk_size=CHUNK_BYTES):
                fh.write(chunk)
                digest.update(chunk)
                size += len(chunk)
        if size != ref.bytes or digest.hexdigest() != ref.sha256:
            path.unlink(missing_ok=True)
            raise ChecksumError(
                f"{name}: got {size} bytes sha256 {digest.hexdigest()}, "
                f"expected {ref.bytes} bytes sha256 {ref.sha256}"
            )
        out[name] = path
    return out
