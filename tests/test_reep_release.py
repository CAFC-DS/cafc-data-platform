import hashlib
import json

import pytest

from python.extract.reep.release import ChecksumError, download, fetch_release

BASE = "https://data.reep.football/"
BRIDGES = b"bridges-payload-bytes" * 10
LICENSE = b"CC0"


def _sha(b):
    return hashlib.sha256(b).hexdigest()


RELEASE_JSON = json.dumps({
    "schema": "reep-public-release/v4",
    "stamp": "2026-11-23.1",
    "generated_at": "2026-11-23T04:36:19.989530+00:00",
    "files": {
        "bridges.csv.gz": {"key": "releases/2026-11-23.1/objects/x/bridges.csv.gz", "sha256": _sha(BRIDGES), "bytes": len(BRIDGES)},
        "LICENSE.txt": {"key": "releases/2026-11-23.1/objects/x/LICENSE.txt", "sha256": _sha(LICENSE), "bytes": len(LICENSE)},
    },
}).encode()
LATEST_JSON = json.dumps({
    "stamp": "2026-11-23.1",
    "release": {"key": "releases/2026-11-23.1/release.json", "sha256": _sha(RELEASE_JSON), "bytes": len(RELEASE_JSON)},
}).encode()


class FakeResponse:
    def __init__(self, body):
        self.content = body

    def raise_for_status(self):
        pass

    def iter_content(self, chunk_size=1):
        for i in range(0, len(self.content), chunk_size):
            yield self.content[i:i + chunk_size]


class FakeSession:
    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def get(self, url, stream=False, timeout=None):
        self.calls.append((url, timeout))
        return FakeResponse(self.routes[url])


def _session(bridges=BRIDGES):
    return FakeSession({
        BASE + "releases/latest.json": LATEST_JSON,
        BASE + "releases/2026-11-23.1/release.json": RELEASE_JSON,
        BASE + "releases/2026-11-23.1/objects/x/bridges.csv.gz": bridges,
        BASE + "releases/2026-11-23.1/objects/x/LICENSE.txt": LICENSE,
    })


def test_fetch_release_follows_latest_to_release_json():
    release = fetch_release(_session())
    assert release.stamp == "2026-11-23.1"
    assert release.generated_at == "2026-11-23T04:36:19.989530+00:00"
    assert release.manifest_sha256 == _sha(RELEASE_JSON)
    assert "bridges.csv.gz" in release.files
    assert release.files["bridges.csv.gz"].bytes == len(BRIDGES)


def test_fetch_release_rejects_tampered_release_json():
    s = _session()
    s.routes[BASE + "releases/2026-11-23.1/release.json"] = RELEASE_JSON + b" "
    with pytest.raises(ChecksumError, match="release.json"):
        fetch_release(s)


def test_download_verifies_sha256(tmp_path):
    s = _session()
    release = fetch_release(s)
    out = download(release, ["bridges.csv.gz"], tmp_path, s)
    assert out["bridges.csv.gz"] == tmp_path / "bridges.csv.gz"
    assert out["bridges.csv.gz"].read_bytes() == BRIDGES
    assert s.calls[-1][1] == 300


def test_download_rejects_bad_checksum(tmp_path):
    release = fetch_release(_session())
    bad = _session(bridges=b"X" + BRIDGES[1:])
    with pytest.raises(ChecksumError, match="bridges.csv.gz"):
        download(release, ["bridges.csv.gz"], tmp_path, bad)


def test_download_rejects_short_file(tmp_path):
    release = fetch_release(_session())
    short = _session(bridges=BRIDGES[:-5])
    with pytest.raises(ChecksumError, match="bridges.csv.gz"):
        download(release, ["bridges.csv.gz"], tmp_path, short)
