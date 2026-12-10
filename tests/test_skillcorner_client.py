import pytest

from python.extract.skillcorner.client import Client, SkillCornerError, redact

TOKEN = "SECRET123"


class FakeResponse:
    def __init__(self, status_code=200, json_data=None, text=""):
        self.status_code = status_code
        self.ok = 200 <= status_code < 300
        self._json = json_data
        self.text = text

    def json(self):
        return self._json


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, dict(params or {})))
        item = self.responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


def make_client(responses):
    session = FakeSession(responses)
    return Client(TOKEN, base="https://example.test/api", session=session, sleep=lambda s: None), session


def test_retries_then_succeeds_on_503():
    client, session = make_client([FakeResponse(503), FakeResponse(503), FakeResponse(200, {"ok": 1})])
    assert client.get_json("/competitions/") == {"ok": 1}
    assert len(session.calls) == 3


def test_raises_after_four_failures_without_token_in_message():
    client, session = make_client([FakeResponse(503)] * 4)
    with pytest.raises(SkillCornerError) as exc:
        client.get_json("/competitions/")
    assert TOKEN not in str(exc.value)
    assert len(session.calls) == 4


def test_connection_errors_are_retried_and_never_leak_token():
    import requests

    err = requests.ConnectionError(f"https://example.test/api/x/?token={TOKEN}")
    client, session = make_client([err] * 4)
    with pytest.raises(SkillCornerError) as exc:
        client.get_json("/x/")
    assert TOKEN not in str(exc.value)
    assert exc.value.__cause__ is None
    assert len(session.calls) == 4


def test_403_raises_immediately_with_status():
    client, session = make_client([FakeResponse(403)])
    with pytest.raises(SkillCornerError) as exc:
        client.get_json("/physical/")
    assert exc.value.status == 403
    assert len(session.calls) == 1


def test_token_sent_as_query_param():
    client, session = make_client([FakeResponse(200, {})])
    client.get_json("/competitions/", {"a": 1})
    assert session.calls[0][1] == {"token": TOKEN, "a": 1}


def test_pages_offset_collects_all_and_checks_count():
    client, _ = make_client([
        FakeResponse(200, {"count": 3, "next": "n", "results": [{"i": 1}, {"i": 2}]}),
        FakeResponse(200, {"count": 3, "next": None, "results": [{"i": 3}]}),
    ])
    assert client.pages_offset("/matches/", limit=2) == [{"i": 1}, {"i": 2}, {"i": 3}]

    client, _ = make_client([
        FakeResponse(200, {"count": 4, "next": "n", "results": [{"i": 1}, {"i": 2}]}),
        FakeResponse(200, {"count": 4, "next": None, "results": [{"i": 3}]}),
    ])
    with pytest.raises(SkillCornerError):
        client.pages_offset("/matches/", limit=2)


def test_pages_offset_rejects_empty_intermediate_page():
    client, _ = make_client([FakeResponse(200, {"count": 3, "next": "n", "results": []})])
    with pytest.raises(SkillCornerError):
        client.pages_offset("/matches/")


def test_pages_offset_accepts_plain_list():
    client, _ = make_client([FakeResponse(200, [{"i": 1}])])
    assert client.pages_offset("/x/") == [{"i": 1}]


def test_pages_cursor_follows_after_and_rejects_repeat():
    client, session = make_client([
        FakeResponse(200, {"count": 3, "next": "https://x/api/physical/?after=abc", "results": [{"i": 1}, {"i": 2}]}),
        FakeResponse(200, {"count": 3, "next": None, "results": [{"i": 3}]}),
    ])
    assert client.pages_cursor("/physical/") == [{"i": 1}, {"i": 2}, {"i": 3}]
    assert session.calls[1][1]["after"] == "abc"

    client, _ = make_client([
        FakeResponse(200, {"count": 9, "next": "https://x/?after=abc", "results": [{"i": 1}]}),
        FakeResponse(200, {"count": 9, "next": "https://x/?after=abc", "results": [{"i": 2}]}),
    ])
    with pytest.raises(SkillCornerError):
        client.pages_cursor("/physical/")


def test_pages_cursor_checks_total_against_count():
    client, _ = make_client([FakeResponse(200, {"count": 5, "next": None, "results": [{"i": 1}]})])
    with pytest.raises(SkillCornerError):
        client.pages_cursor("/physical/")


def test_get_csv_parses_rows():
    client, _ = make_client([FakeResponse(200, text="a,b\n1,2\n")])
    assert client.get_csv("/match/1/dynamic_events/") == [{"a": "1", "b": "2"}]


def test_redact_nested():
    assert redact({"p": ["x SECRET123 y"]}, TOKEN) == {"p": ["x [REDACTED] y"]}
    assert redact(5, TOKEN) == 5
