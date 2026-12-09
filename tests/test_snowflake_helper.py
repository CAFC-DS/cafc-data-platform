"""python/_snowflake.get_connection key sources: a key file locally, PEM text on Railway."""
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa

from python import _snowflake


def _pem():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    return key, key.private_bytes(serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8,
                                  serialization.NoEncryption()).decode()


def _capture(monkeypatch):
    seen = {}
    monkeypatch.setattr(_snowflake.snowflake.connector, "connect", lambda **kw: seen.update(kw) or "conn")
    monkeypatch.setattr(_snowflake, "load_env", lambda *a, **k: None)
    monkeypatch.setenv("SNOWFLAKE_ACCOUNT", "acct")
    monkeypatch.setenv("SNOWFLAKE_USER", "user")
    return seen


def test_pem_text_env_is_used_without_a_key_file(monkeypatch):
    # Railway stores the PEM in a variable, with newlines escaped as \n.
    seen = _capture(monkeypatch)
    key, pem = _pem()
    monkeypatch.delenv("SNOWFLAKE_PRIVATE_KEY_PATH", raising=False)
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY", pem.replace("\n", "\\n"))
    assert _snowflake.get_connection() == "conn"
    assert seen["private_key"].private_numbers() == key.private_numbers()


def test_key_file_path_still_works(monkeypatch, tmp_path):
    seen = _capture(monkeypatch)
    key, pem = _pem()
    path = tmp_path / "k.pem"
    path.write_text(pem)
    monkeypatch.delenv("SNOWFLAKE_PRIVATE_KEY", raising=False)
    monkeypatch.setenv("SNOWFLAKE_PRIVATE_KEY_PATH", str(path))
    _snowflake.get_connection()
    assert seen["private_key"].private_numbers() == key.private_numbers()
