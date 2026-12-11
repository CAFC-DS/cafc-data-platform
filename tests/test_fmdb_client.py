import pytest
import requests

from python.extract.fmdb.client import FmdbClient, FmdbError, redact

KEY = "sekret-key-123"


class FakeResponse:
    def __init__(self, status=200, body=None, text=""):
        self.status_code = status
        self._body = body
        self.text = text or ""

    def json(self):
        return self._body


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, params=None, headers=None, timeout=None, allow_redirects=True):
        self.calls.append({"allow_redirects": allow_redirects, "url": url, "params": dict(params or {}), "headers": dict(headers or {}), "timeout": timeout})
        r = self.responses.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


class FakeTime:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def clock(self):
        return self.now

    def sleep(self, s):
        self.sleeps.append(s)
        self.now += s


def make(responses, rate=1.2):
    t = FakeTime()
    s = FakeSession(responses)
    return FmdbClient(KEY, rate_per_s=rate, session=s, sleep=t.sleep, clock=t.clock), s, t


def page(data, token=None, total=None):
    return FakeResponse(200, {"meta": {"continuationToken": token, "numTotalRecords": total}, "data": data})


def test_sends_api_key_header():
    c, s, _ = make([page([])])
    c.get("players")
    call = s.calls[0]
    assert call["headers"]["x-api-key"] == KEY
    assert call["headers"]["User-Agent"] == "cafc-data-platform-fmdb-sync"
    assert call["url"] == "https://api.fmdb.pro/api/players"
    assert call["timeout"] == 300
    assert KEY not in call["url"] and KEY not in str(call["params"])


def test_iter_pages_follows_token_until_null():
    c, s, _ = make([page([{"id": 1}], "a"), page([{"id": 2}], "b"), page([{"id": 3}], None)])
    pages = list(c.iter_pages("players", {"sex": "Male"}))
    assert pages == [[{"id": 1}], [{"id": 2}], [{"id": 3}]]
    assert s.calls[0]["params"] == {"sex": "Male", "continuation": "true"}
    assert s.calls[1]["params"] == {"sex": "Male", "continuation": "true", "continuationToken": "a"}
    assert s.calls[2]["params"]["continuationToken"] == "b"


def test_rate_limit_spaces_requests():
    c, _, t = make([page([]), page([]), page([])])
    for _ in range(3):
        c.get("players")
    assert sum(t.sleeps) >= 2 / 1.2 - 1e-9


def test_retries_429_then_succeeds():
    c, _, t = make([FakeResponse(429), FakeResponse(429), page([{"id": 1}])])
    assert c.get("players")["data"] == [{"id": 1}]
    assert len([x for x in t.sleeps if x >= 1.0]) == 2


def test_gives_up_after_six_tries():
    c, s, _ = make([FakeResponse(503)] * 6)
    with pytest.raises(FmdbError):
        c.get("players")
    assert len(s.calls) == 6


def test_retries_timeouts_and_connection_errors():
    c, s, _ = make([requests.Timeout("t"), requests.ConnectionError("c"), page([])])
    c.get("players")
    assert len(s.calls) == 3


def test_non_retryable_4xx_fails_fast():
    c, s, _ = make([FakeResponse(404, text="nope")])
    with pytest.raises(FmdbError):
        c.get("players")
    assert len(s.calls) == 1


def test_error_message_redacts_key():
    exc = requests.ConnectionError(f"failed for header x-api-key: {KEY}")
    c, _, _ = make([exc] * 6)
    with pytest.raises(FmdbError) as ei:
        c.get("players")
    assert "***" in str(ei.value)
    assert KEY not in str(ei.value)


def test_http_error_body_redacted():
    c, _, _ = make([FakeResponse(403, text=f"bad key {KEY}")])
    with pytest.raises(FmdbError) as ei:
        c.get("players")
    assert KEY not in str(ei.value) and "***" in str(ei.value)


def test_repr_does_not_show_key():
    c, _, _ = make([])
    assert KEY not in repr(c) and KEY not in str(c)


def test_count_uses_page_size_one():
    c, s, _ = make([page([{"id": 1}], None, total=97331)])
    assert c.count("players", {"sex": "Male"}) == 97331
    p = s.calls[0]["params"]
    assert p["pageSize"] == 1 and p["includeFields"] == "id" and p["sex"] == "Male"


def test_get_text_same_auth_and_retries():
    c, s, _ = make([FakeResponse(500), FakeResponse(200, text="<svg/>")])
    assert c.get_text("https://api.fmdb.pro/api/kit/abc.svg") == "<svg/>"
    assert s.calls[1]["headers"]["x-api-key"] == KEY
    assert s.calls[1]["url"] == "https://api.fmdb.pro/api/kit/abc.svg"


def test_redact():
    assert redact(f"a {KEY} b {KEY}", KEY) == "a *** b ***"
    assert redact("abc", "") == "abc"


def test_get_text_off_host_url_raises_without_request():
    c, s, _ = make([FakeResponse(200, text="x")])
    for url in ["https://evil.example.com/kit/a.svg", "https://api.fmdb.pro.evil.com/a.svg", "https://user@evil.com/a.svg"]:
        with pytest.raises(FmdbError):
            c.get_text(url)
    assert s.calls == []


def test_get_text_http_url_raises_without_request():
    c, s, _ = make([FakeResponse(200, text="x")])
    with pytest.raises(FmdbError):
        c.get_text("http://api.fmdb.pro/api/kit/a.svg")
    assert s.calls == []


def test_redirects_not_followed_and_3xx_is_error():
    c, s, _ = make([FakeResponse(302, text="moved")])
    with pytest.raises(FmdbError) as ei:
        c.get("players")
    assert "302" in str(ei.value)
    assert len(s.calls) == 1
    assert s.calls[0]["allow_redirects"] is False


def test_allow_redirects_false_on_get_text():
    c, s, _ = make([FakeResponse(200, text="<svg/>")])
    c.get_text("https://api.fmdb.pro/api/kit/a.svg")
    assert s.calls[0]["allow_redirects"] is False


def test_non_requests_exception_wrapped_and_redacted():
    c, _, _ = make([RuntimeError(f"boom {KEY}")] * 6)
    with pytest.raises(FmdbError) as ei:
        c.get("players")
    assert KEY not in str(ei.value) and "***" in str(ei.value)


def _tb(exc):
    import traceback
    return "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))


def test_no_cause_or_context_and_key_absent_from_traceback_connection_error():
    c, _, _ = make([requests.ConnectionError(f"x {KEY}")] * 6)
    with pytest.raises(FmdbError) as ei:
        c.get("players")
    assert ei.value.__cause__ is None and ei.value.__context__ is None
    assert KEY not in _tb(ei.value)


def test_no_cause_or_context_and_key_absent_from_traceback_invalid_json():
    class BadJson(FakeResponse):
        def json(self):
            raise ValueError(f"bad json {KEY}")

    c, _, _ = make([BadJson(200)])
    with pytest.raises(FmdbError) as ei:
        c.get("players")
    assert ei.value.__cause__ is None and ei.value.__context__ is None
    assert KEY not in _tb(ei.value)
