from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "dbt"


def read(p):
    return (ROOT / p).read_text()


def test_one_licence_macro_used_by_model_and_test():
    assert "macro wikimedia_free_licence" in read("macros/wikimedia_free_licence.sql")
    assert "wikimedia_free_licence(" in read("models/staging/wikimedia/int_cafc_player_photos.sql")
    assert "wikimedia_free_licence(" in read("tests/wikimedia_photo_free_licence.sql")


def test_licence_macro_excludes_nc_nd():
    m = read("macros/wikimedia_free_licence.sql")
    assert "NC|ND" in m


def test_thumbnail_is_url_encoded():
    s = read("models/staging/wikimedia/int_cafc_player_photos.sql")
    for enc in ("%25", "%3F", "%26", "%2B", "%22"):
        assert enc in s


def test_photo_date_parsed_per_candidate():
    s = read("models/staging/wikimedia/stg_wikimedia__commons_files.sql")
    assert s.count("try_to_date") >= 3
