import base64
import contextlib
import hashlib
import json
import socket
import threading
import urllib.request
from typing import Any
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest

from dbt.adapters.altertable.oauth import (
    OAUTH_CLIENT_ID,
    AltertableAuthError,
    AltertableHttpError,
    BrowserLogin,
    BrowserLoginSettings,
    parse_callback,
    pkce_pair,
)

BASE = "https://app.test.local"
SETTINGS = BrowserLoginSettings(control_plane_url=BASE)
WHOAMI = {
    "principal": {"id": "usr_1", "type": "User", "name": "Ada"},
    "organization": {"slug": "acme"},
    "environment_slug": "production",
}


class FakeStore:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    def get(self, key: str) -> str | None:
        return self.values.get(key)

    def set(self, key: str, value: str) -> None:
        self.values[key] = value

    def delete(self, key: str) -> None:
        self.values.pop(key, None)


class FakeClock:
    def __init__(self, now: float = 1_000_000.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class FakeServer:
    """Stands in for the control plane: records requests and answers like the real one."""

    def __init__(self) -> None:
        self.requests: list[tuple[str, str, dict[str, str], Any]] = []
        self.whoami = dict(WHOAMI)
        self.issued_tokens = 0
        self.issued_credentials = 0
        self.reject_refresh = False
        self.revoked_tokens: set[str] = set()
        self.expected_challenge: str | None = None

    def __call__(self, method: str, url: str, headers: Any, body: bytes | None) -> Any:
        path = urlsplit(url).path
        payload: Any = None
        if body is not None:
            if headers.get("Content-Type") == "application/json":
                payload = json.loads(body)
            else:
                payload = {k: v[0] for k, v in parse_qs(body.decode()).items()}
        self.requests.append((method, path, dict(headers), payload))

        if path == "/oauth/token":
            assert payload["client_id"] == OAUTH_CLIENT_ID
            if payload["grant_type"] == "refresh_token" and self.reject_refresh:
                raise AltertableHttpError(400, method, url, "invalid_grant")
            if payload["grant_type"] == "authorization_code":
                digest = hashlib.sha256(payload["code_verifier"].encode()).digest()
                challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
                assert challenge == self.expected_challenge
                assert payload["code"] == "the-code"
            self.issued_tokens += 1
            return {
                "access_token": f"at-{self.issued_tokens}",
                "refresh_token": f"rt-{self.issued_tokens}",
                "expires_in": 3600,
            }

        token = headers["Authorization"].removeprefix("Bearer ")
        if token in self.revoked_tokens:
            raise AltertableHttpError(401, method, url, "unauthorized")
        if path == "/rest/v1/whoami":
            return self.whoami
        if path == "/rest/v1/users/usr_1/environments/production/credentials":
            self.issued_credentials += 1
            return {
                "credential": {
                    "username": f"lh-{self.issued_credentials}",
                    "expires_at": payload["expires_at"],
                },
                "password": f"pw-{self.issued_credentials}",
            }
        raise AssertionError(f"unexpected request {method} {path}")

    def paths(self) -> list[str]:
        return [path for _, path, _, _ in self.requests]


class FakeBrowser:
    """Plays the user approving the sign-in: follows the redirect with a code."""

    def __init__(self, server: FakeServer, response: dict[str, str] | None = None) -> None:
        self.server = server
        self.response = response
        self.opened: list[str] = []

    def __call__(self, url: str) -> None:
        self.opened.append(url)
        query = {k: v[0] for k, v in parse_qs(urlsplit(url).query).items()}
        self.server.expected_challenge = query["code_challenge"]
        params = self.response or {"code": "the-code", "state": query["state"]}
        callback = f"{query['redirect_uri']}?{urlencode(params)}"

        def follow() -> None:
            with contextlib.suppress(Exception):  # error responses are 400s
                urllib.request.urlopen(callback, timeout=5).read()

        threading.Thread(target=follow, daemon=True).start()


def make_login(
    server: FakeServer,
    *,
    store: FakeStore | None = None,
    clock: FakeClock | None = None,
    settings: BrowserLoginSettings = SETTINGS,
    browser: Any = None,
    login_timeout: float = 5.0,
) -> tuple[BrowserLogin, FakeBrowser]:
    browser = browser or FakeBrowser(server)
    login = BrowserLogin(
        settings,
        store=store,
        http=server,
        open_browser=browser,
        clock=clock or FakeClock(),
        login_timeout=login_timeout,
    )
    return login, browser


def test_pkce_challenge_is_s256_of_verifier():
    verifier, challenge = pkce_pair()

    digest = hashlib.sha256(verifier.encode()).digest()
    assert challenge == base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
    assert 43 <= len(verifier) <= 128


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        ({"code": "c", "state": "s"}, ("c", None)),
        ({"code": "c", "state": "other"}, (None, "OAuth state mismatch; aborting sign-in.")),
        ({"state": "s"}, (None, "Authorization response was missing the code parameter.")),
        (
            {"error": "access_denied", "error_description": "no"},
            (None, "Authorization failed: access_denied (no)"),
        ),
    ],
)
def test_parse_callback(params, expected):
    assert parse_callback(params, "s") == expected


def test_signs_in_through_the_browser_and_creates_a_lakehouse_credential():
    server = FakeServer()
    login, browser = make_login(server)

    assert login.lakehouse_credentials() == ("lh-1", "pw-1")

    assert len(browser.opened) == 1
    authorize = urlsplit(browser.opened[0])
    query = parse_qs(authorize.query)
    assert f"{authorize.scheme}://{authorize.netloc}{authorize.path}" == f"{BASE}/oauth/authorize"
    assert query["client_id"] == [OAUTH_CLIENT_ID]
    assert query["scope"] == ["management"]
    assert query["code_challenge_method"] == ["S256"]
    assert query["redirect_uri"][0].startswith("http://127.0.0.1:")
    assert server.paths() == [
        "/oauth/token",
        "/rest/v1/whoami",
        "/rest/v1/users/usr_1/environments/production/credentials",
    ]
    _, _, headers, payload = server.requests[-1]
    assert headers["Authorization"] == "Bearer at-1"
    assert payload["label"].startswith("dbt-altertable/")


def test_preselects_organization_and_environment_on_the_sign_in_page():
    server = FakeServer()
    settings = BrowserLoginSettings(
        control_plane_url=BASE, organization="acme", environment="production"
    )
    login, browser = make_login(server, settings=settings)

    login.lakehouse_credentials()

    query = parse_qs(urlsplit(browser.opened[0]).query)
    assert query["organization"] == ["acme"]
    assert query["environment"] == ["production"]


def test_reuses_the_credential_within_the_process():
    server = FakeServer()
    login, browser = make_login(server)

    login.lakehouse_credentials()
    assert login.lakehouse_credentials() == ("lh-1", "pw-1")

    assert len(browser.opened) == 1
    assert server.issued_credentials == 1


def test_reuses_the_stored_credential_in_a_new_process():
    server, store = FakeServer(), FakeStore()
    make_login(server, store=store)[0].lakehouse_credentials()

    login, browser = make_login(server, store=store)

    assert login.lakehouse_credentials() == ("lh-1", "pw-1")
    assert browser.opened == []
    assert server.issued_credentials == 1


def test_creates_a_new_credential_when_the_cached_one_is_about_to_expire():
    server, clock = FakeServer(), FakeClock()
    login, browser = make_login(server, clock=clock)
    login.lakehouse_credentials()

    clock.now += 2 * 3600 - 10 * 60  # 10 minutes left on the 2h credential
    server.requests.clear()

    assert login.lakehouse_credentials() == ("lh-2", "pw-2")
    assert len(browser.opened) == 1
    # The access token is refreshed (it expired after 1h), without a browser.
    assert server.paths()[0] == "/oauth/token"
    assert server.requests[0][3]["grant_type"] == "refresh_token"
    assert server.requests[0][3]["refresh_token"] == "rt-1"


def test_signs_in_again_when_the_refresh_token_is_rejected():
    server, clock = FakeServer(), FakeClock()
    login, browser = make_login(server, clock=clock)
    login.lakehouse_credentials()

    clock.now += 3 * 3600
    server.reject_refresh = True

    assert login.lakehouse_credentials() == ("lh-2", "pw-2")
    assert len(browser.opened) == 2


def test_refresh_failures_other_than_a_rejected_grant_surface():
    server, clock = FakeServer(), FakeClock()
    login, browser = make_login(server, clock=clock)
    login.lakehouse_credentials()
    clock.now += 3 * 3600

    def unavailable(method, url, headers, body):
        raise AltertableHttpError(503, method, url, "unavailable")

    login._http = unavailable

    with pytest.raises(AltertableHttpError, match="503"):
        login.lakehouse_credentials()
    assert len(browser.opened) == 1


def test_signs_in_again_when_the_cached_access_token_is_revoked():
    server, store = FakeServer(), FakeStore()
    first, _ = make_login(server, store=store)
    first.lakehouse_credentials()
    first.invalidate_lakehouse_credentials("lh-1")
    server.revoked_tokens.add("at-1")

    login, browser = make_login(server, store=store)

    assert login.lakehouse_credentials() == ("lh-2", "pw-2")
    assert len(browser.opened) == 1


def test_invalidate_forgets_only_the_rejected_credential():
    server = FakeServer()
    login, _ = make_login(server)
    login.lakehouse_credentials()

    login.invalidate_lakehouse_credentials("someone-else")
    assert login.lakehouse_credentials() == ("lh-1", "pw-1")

    login.invalidate_lakehouse_credentials("lh-1")
    assert login.lakehouse_credentials() == ("lh-2", "pw-2")


def test_rejects_a_sign_in_to_another_environment():
    server, store = FakeServer(), FakeStore()
    settings = BrowserLoginSettings(control_plane_url=BASE, environment="staging")
    login, browser = make_login(server, store=store, settings=settings)

    with pytest.raises(AltertableAuthError, match="environment 'production'.*'staging'"):
        login.lakehouse_credentials()
    assert server.issued_credentials == 0
    # The next dbt command signs in again; this one does not open another tab.
    assert json.loads(store.values[settings.cache_key])["access_token"] is None
    with pytest.raises(AltertableAuthError, match="environment 'production'.*'staging'"):
        login.lakehouse_credentials()
    assert len(browser.opened) == 1


def test_rejects_identities_that_cannot_hold_lakehouse_credentials():
    server = FakeServer()
    server.whoami = {**WHOAMI, "principal": {"id": "x", "type": "Robot"}}
    login, _ = make_login(server)

    with pytest.raises(AltertableAuthError, match="Cannot create lakehouse credentials"):
        login.lakehouse_credentials()


def test_reports_a_denied_authorization():
    server = FakeServer()
    browser = FakeBrowser(server, response={"error": "access_denied"})
    login, _ = make_login(server, browser=browser)

    with pytest.raises(AltertableAuthError, match="access_denied"):
        login.lakehouse_credentials()
    with pytest.raises(AltertableAuthError, match="access_denied"):
        login.lakehouse_credentials()
    assert len(browser.opened) == 1


def test_times_out_when_the_browser_never_comes_back():
    server = FakeServer()
    login, _ = make_login(server, browser=lambda url: None, login_timeout=0.2)

    with pytest.raises(AltertableAuthError, match="Timed out"):
        login.lakehouse_credentials()


def test_an_idle_connection_neither_blocks_the_callback_nor_outlives_the_sign_in_deadline():
    server = FakeServer()
    browser = FakeBrowser(server)
    idle: list[socket.socket] = []

    def connect_idle_then_follow_the_redirect(url: str) -> None:
        redirect = urlsplit(parse_qs(urlsplit(url).query)["redirect_uri"][0])
        idle.append(socket.create_connection((redirect.hostname, redirect.port)))
        browser(url)

    login, _ = make_login(server, browser=connect_idle_then_follow_the_redirect, login_timeout=1)

    signed_in: list[tuple[str, str]] = []
    sign_in = threading.Thread(
        target=lambda: signed_in.append(login.lakehouse_credentials()), daemon=True
    )
    sign_in.start()
    sign_in.join(timeout=3)

    assert signed_in == [("lh-1", "pw-1")]
    idle[0].settimeout(3)
    assert idle[0].recv(1) == b""


def test_concurrent_connections_share_one_sign_in():
    server = FakeServer()
    login, browser = make_login(server)
    results: list[tuple[str, str]] = []

    threads = [
        threading.Thread(target=lambda: results.append(login.lakehouse_credentials()))
        for _ in range(4)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert results == [("lh-1", "pw-1")] * 4
    assert len(browser.opened) == 1


@pytest.mark.parametrize(
    "url", ["http://app.altertable.ai", "ftp://app.altertable.ai", "app.altertable.ai"]
)
def test_rejects_insecure_control_plane_urls(url):
    with pytest.raises(AltertableAuthError, match="https://"):
        BrowserLogin(BrowserLoginSettings(control_plane_url=url))


@pytest.mark.parametrize("url", ["https://app.altertable.ai/", "http://localhost:3000"])
def test_accepts_https_and_local_control_plane_urls(url):
    BrowserLogin(BrowserLoginSettings(control_plane_url=url))
