"""Browser sign-in (``authenticator: externalbrowser``), following ``altertable login``.

The OAuth access token only reaches the management API (``/rest/v1``). It is used to create a
short-lived lakehouse credential for the signed-in user, and the Flight SQL client signs in with
that username and password as it would with any other.

Tokens and the lakehouse credential are kept for the process and between dbt commands (see
``token_cache``), so the browser opens once rather than on every dbt command.
"""

import base64
import hashlib
import json
import secrets
import socket
import sys
import threading
import time
import urllib.error
import urllib.request
import webbrowser
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, quote, urlencode, urlsplit

from dbt.adapters.events.logging import AdapterLogger
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.altertable.__version__ import version
from dbt.adapters.altertable.token_cache import SecretStore, default_store

logger = AdapterLogger("Altertable")

DEFAULT_CONTROL_PLANE_URL = "https://app.altertable.ai"
OAUTH_CLIENT_ID = "altertable_cli"
OAUTH_SCOPE = "management"
USER_AGENT = f"dbt-altertable/{version}"

LOGIN_TIMEOUT_SECONDS = 180.0
HTTP_TIMEOUT_SECONDS = 30.0
LAKEHOUSE_CREDENTIAL_TTL = timedelta(hours=2)
# A cached credential is reused only while it has at least this long left, so a dbt command does
# not start with a credential about to expire.
LAKEHOUSE_CREDENTIAL_REUSE_MARGIN_SECONDS = 15 * 60.0
ACCESS_TOKEN_REFRESH_MARGIN_SECONDS = 60.0

_PRINCIPAL_COLLECTIONS = {"User": "users", "ServiceAccount": "service_accounts"}


class AltertableAuthError(DbtRuntimeError):
    """Browser sign-in or lakehouse credential creation failed."""


class AltertableHttpError(AltertableAuthError):
    def __init__(self, status: int, method: str, url: str, detail: str) -> None:
        self.status = status
        super().__init__(f"{method} {url} failed with HTTP {status}: {detail}")


# ---------------------------------------------------------------------------
# HTTP


HttpRequest = Callable[[str, str, Mapping[str, str], bytes | None], Any]


def http_request(method: str, url: str, headers: Mapping[str, str], body: bytes | None) -> Any:
    """Send a request and return its decoded JSON body; raise ``AltertableHttpError`` otherwise."""
    request = urllib.request.Request(
        url,
        data=body,
        method=method,
        headers={"Accept": "application/json", "User-Agent": USER_AGENT, **headers},
    )
    try:
        with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT_SECONDS) as response:
            raw = response.read()
    except urllib.error.HTTPError as e:
        detail = e.read().decode("utf-8", errors="replace")[:500] or e.reason
        raise AltertableHttpError(e.code, method, url, str(detail)) from None
    except urllib.error.URLError as e:
        raise AltertableAuthError(f"{method} {url} failed: {e.reason}") from None
    return json.loads(raw) if raw else {}


def _form(fields: Mapping[str, str]) -> tuple[dict[str, str], bytes]:
    return {"Content-Type": "application/x-www-form-urlencoded"}, urlencode(fields).encode()


# ---------------------------------------------------------------------------
# Loopback redirect (RFC 8252)


def pkce_pair() -> tuple[str, str]:
    """Return a PKCE ``(verifier, S256 challenge)`` pair."""
    verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")
    return verifier, challenge


class _CallbackServer(ThreadingHTTPServer):
    """Serves ``/callback`` on 127.0.0.1 until the authorization response arrives.

    Threaded, as browsers open idle speculative connections (bpo-31639).
    """

    def __init__(self, expected_state: str) -> None:
        super().__init__(("127.0.0.1", 0), _CallbackHandler)
        self.expected_state = expected_state
        self.code: str | None = None
        self.error: str | None = None
        self.deadline = 0.0

    @property
    def redirect_uri(self) -> str:
        return f"http://127.0.0.1:{self.server_address[1]}/callback"

    def get_request(self) -> tuple[socket.socket, Any]:
        connection, address = super().get_request()
        # settimeout(0) would make the socket non-blocking.
        connection.settimeout(max(self.deadline - time.monotonic(), 0.01))
        return connection, address

    def wait_for_code(self, timeout: float) -> str:
        self.deadline = time.monotonic() + timeout
        self.timeout = 0.5
        while self.code is None and self.error is None:
            if time.monotonic() >= self.deadline:
                raise AltertableAuthError(
                    f"Timed out waiting for browser sign-in ({int(timeout)} seconds)."
                )
            self.handle_request()
        if self.error is not None:
            raise AltertableAuthError(self.error)
        assert self.code is not None
        return self.code


class _CallbackHandler(BaseHTTPRequestHandler):
    server: _CallbackServer

    def do_GET(self) -> None:
        url = urlsplit(self.path)
        if url.path != "/callback":
            self.send_response(404)
            self.end_headers()
            return
        params = {key: values[0] for key, values in parse_qs(url.query).items()}
        code, error = parse_callback(params, self.server.expected_state)
        # Plain text: the message can echo the provider's error_description.
        self.send_response(200 if code else 400)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.end_headers()
        message = "Signed in. You can close this tab and return to dbt." if code else error
        self.wfile.write((message or "").encode("utf-8"))
        self.server.code, self.server.error = code, error

    def log_message(self, format: str, *args: Any) -> None:
        pass


def parse_callback(params: Mapping[str, str], expected_state: str) -> tuple[str | None, str | None]:
    """Return ``(code, None)`` for a valid authorization response, ``(None, error)`` otherwise."""
    if error := params.get("error"):
        description = params.get("error_description")
        return None, f"Authorization failed: {error}" + (f" ({description})" if description else "")
    if params.get("state") != expected_state:
        return None, "OAuth state mismatch; aborting sign-in."
    if not (code := params.get("code")):
        return None, "Authorization response was missing the code parameter."
    return code, None


def _announce(authorize_url: str) -> None:
    # stderr, so the prompt shows whatever dbt's log settings are.
    print(
        "Opening your browser to sign in to Altertable...\n"
        f"If it doesn't open, visit: {authorize_url}",
        file=sys.stderr,
        flush=True,
    )


# ---------------------------------------------------------------------------
# Session state


@dataclass
class _Session:
    access_token: str | None = None
    access_token_expires_at: float = 0.0
    refresh_token: str | None = None
    username: str | None = None
    password: str | None = None
    credential_expires_at: float = 0.0

    def clear_tokens(self) -> None:
        self.access_token = None
        self.access_token_expires_at = 0.0
        self.refresh_token = None

    def clear_credential(self) -> None:
        self.username = None
        self.password = None
        self.credential_expires_at = 0.0


# ---------------------------------------------------------------------------
# Browser login


@dataclass(frozen=True)
class BrowserLoginSettings:
    control_plane_url: str = DEFAULT_CONTROL_PLANE_URL
    organization: str | None = None
    environment: str | None = None

    @property
    def base_url(self) -> str:
        return self.control_plane_url.rstrip("/")

    @property
    def cache_key(self) -> str:
        return "|".join(
            [self.base_url, OAUTH_CLIENT_ID, self.organization or "", self.environment or ""]
        )


def validate_control_plane_url(url: str) -> None:
    parts = urlsplit(url)
    if parts.scheme == "https" and parts.netloc:
        return
    if parts.scheme == "http" and parts.hostname in {"localhost", "127.0.0.1", "::1"}:
        return
    raise AltertableAuthError(
        f"control_plane_url must be an https:// URL (http:// only for localhost), got {url!r}."
    )


class BrowserLogin:
    """Signs in through the browser and provides lakehouse credentials for one set of settings.

    Thread-safe: dbt opens one connection per thread, and they must share a single sign-in.
    """

    def __init__(
        self,
        settings: BrowserLoginSettings,
        *,
        store: SecretStore | None = None,
        http: HttpRequest = http_request,
        open_browser: Callable[[str], Any] = webbrowser.open,
        clock: Callable[[], float] = time.time,
        login_timeout: float = LOGIN_TIMEOUT_SECONDS,
    ) -> None:
        validate_control_plane_url(settings.control_plane_url)
        self._settings = settings
        self._store = store
        self._http = http
        self._open_browser = open_browser
        self._clock = clock
        self._login_timeout = login_timeout
        self._lock = threading.Lock()
        # A failed sign-in fails the rest of the process: dbt opens several connections, and
        # each must not open the browser again.
        self._sign_in_error: str | None = None
        self._session = self._load()

    def lakehouse_credentials(self) -> tuple[str, str]:
        """Return a lakehouse ``(username, password)``, signing in through the browser if needed."""
        with self._lock:
            session = self._session
            if (
                session.username
                and session.password
                and session.credential_expires_at - self._clock()
                > LAKEHOUSE_CREDENTIAL_REUSE_MARGIN_SECONDS
            ):
                return session.username, session.password

            signed_in_now = False
            token = self._cached_access_token()
            if token is None:
                token, signed_in_now = self._sign_in(), True
            try:
                self._create_lakehouse_credential(token)
            except AltertableHttpError as e:
                # The cached token was revoked: sign in again, once.
                if e.status != 401 or signed_in_now:
                    raise
                logger.debug("Altertable access token rejected; signing in again")
                session.clear_tokens()
                self._create_lakehouse_credential(self._sign_in())
            self._save()
            assert session.username is not None and session.password is not None
            return session.username, session.password

    def invalidate_lakehouse_credentials(self, username: str) -> None:
        """Forget ``username`` after the lakehouse rejected it, so the next call creates another."""
        with self._lock:
            if self._session.username == username:
                self._session.clear_credential()
                self._save()

    # -- tokens --------------------------------------------------------------

    def _cached_access_token(self) -> str | None:
        session = self._session
        if (
            session.access_token
            and session.access_token_expires_at - self._clock()
            > ACCESS_TOKEN_REFRESH_MARGIN_SECONDS
        ):
            return session.access_token
        if not session.refresh_token:
            return None
        headers, body = _form(
            {
                "grant_type": "refresh_token",
                "refresh_token": session.refresh_token,
                "client_id": OAUTH_CLIENT_ID,
            }
        )
        try:
            tokens = self._http("POST", f"{self._settings.base_url}/oauth/token", headers, body)
        except AltertableHttpError as e:
            # Only a rejected grant ends the session (RFC 6749 §5.2); anything else surfaces.
            if e.status not in (400, 401):
                raise
            logger.debug("Altertable sign-in expired or was revoked; signing in again")
            session.clear_tokens()
            return None
        return self._store_tokens(tokens)

    def _sign_in(self) -> str:
        if self._sign_in_error is not None:
            raise AltertableAuthError(self._sign_in_error)
        try:
            return self._sign_in_through_browser()
        except AltertableAuthError as e:
            self._sign_in_error = str(e)
            raise

    def _sign_in_through_browser(self) -> str:
        verifier, challenge = pkce_pair()
        state = secrets.token_urlsafe(32)
        server = _CallbackServer(state)
        try:
            query = {
                "response_type": "code",
                "client_id": OAUTH_CLIENT_ID,
                "redirect_uri": server.redirect_uri,
                "code_challenge": challenge,
                "code_challenge_method": "S256",
                "state": state,
                "scope": OAUTH_SCOPE,
            }
            if self._settings.organization:
                query["organization"] = self._settings.organization
            if self._settings.environment:
                query["environment"] = self._settings.environment
            authorize_url = f"{self._settings.base_url}/oauth/authorize?{urlencode(query)}"
            _announce(authorize_url)
            # In the background: some browsers (e.g. a terminal one set in $BROWSER) only return
            # once the page loads, and the page is the callback this thread is about to serve.
            threading.Thread(
                target=self._open_browser_quietly, args=(authorize_url,), daemon=True
            ).start()
            code = server.wait_for_code(self._login_timeout)
            redirect_uri = server.redirect_uri
        finally:
            server.server_close()

        headers, body = _form(
            {
                "grant_type": "authorization_code",
                "code": code,
                "redirect_uri": redirect_uri,
                "code_verifier": verifier,
                "client_id": OAUTH_CLIENT_ID,
            }
        )
        tokens = self._http("POST", f"{self._settings.base_url}/oauth/token", headers, body)
        return self._store_tokens(tokens)

    def _open_browser_quietly(self, url: str) -> None:
        try:
            self._open_browser(url)
        except Exception as e:
            logger.debug(f"Could not open a browser: {e}")

    def _store_tokens(self, tokens: Mapping[str, Any]) -> str:
        access_token = tokens.get("access_token")
        if not isinstance(access_token, str) or not access_token:
            raise AltertableAuthError("The token response was missing an access_token.")
        session = self._session
        session.access_token = access_token
        session.access_token_expires_at = self._clock() + float(tokens.get("expires_in") or 0)
        if refresh_token := tokens.get("refresh_token"):
            session.refresh_token = refresh_token
        # The new token may belong to another principal: never reuse the old credential.
        session.clear_credential()
        self._save()
        return access_token

    # -- lakehouse credential --------------------------------------------------

    def _management(self, method: str, path: str, token: str, payload: Any = None) -> Any:
        headers = {"Authorization": f"Bearer {token}"}
        body = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload).encode()
        return self._http(method, f"{self._settings.base_url}/rest/v1{path}", headers, body)

    def _create_lakehouse_credential(self, token: str) -> None:
        whoami = self._management("GET", "/whoami", token)
        principal = whoami.get("principal") or {}
        organization = (whoami.get("organization") or {}).get("slug")
        environment = whoami.get("environment_slug")
        collection = _PRINCIPAL_COLLECTIONS.get(principal.get("type", ""))
        if not principal.get("id") or collection is None:
            raise AltertableAuthError(
                "Cannot create lakehouse credentials for this identity; "
                "use username/password authentication instead."
            )
        if not environment:
            raise AltertableAuthError("The sign-in is not bound to an environment.")
        self._check_selection("organization", self._settings.organization, organization)
        self._check_selection("environment", self._settings.environment, environment)

        expires_at = datetime.fromtimestamp(self._clock(), timezone.utc) + LAKEHOUSE_CREDENTIAL_TTL
        created = self._management(
            "POST",
            f"/{collection}/{quote(principal['id'], safe='')}"
            f"/environments/{quote(environment, safe='')}/credentials",
            token,
            {
                "label": USER_AGENT,
                "expires_at": expires_at.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            },
        )
        credential = created.get("credential") or {}
        username, password = credential.get("username"), created.get("password")
        if not username or not password:
            raise AltertableAuthError(
                "The credential creation response was missing a username or password."
            )
        session = self._session
        session.username, session.password = username, password
        session.credential_expires_at = _parse_expiry(credential.get("expires_at"), expires_at)

    def _check_selection(self, field: str, requested: str | None, actual: str | None) -> None:
        if requested and actual and requested != actual:
            # Drop the sign-in, so the next dbt command opens the browser again.
            self._session.clear_tokens()
            self._save()
            self._sign_in_error = (
                f"Signed in to {field} {actual!r}, but the profile sets {field}: {requested!r}. "
                f"Sign in again and pick {requested!r}."
            )
            raise AltertableAuthError(self._sign_in_error)

    # -- persistence ---------------------------------------------------------

    def _load(self) -> _Session:
        raw = self._store.get(self._settings.cache_key) if self._store else None
        if not raw:
            return _Session()
        try:
            return _Session(**json.loads(raw))
        except (TypeError, ValueError):
            return _Session()

    def _save(self) -> None:
        if self._store is not None:
            self._store.set(self._settings.cache_key, json.dumps(asdict(self._session)))


def _parse_expiry(value: Any, fallback: datetime) -> float:
    if isinstance(value, str):
        try:
            return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()
        except ValueError:
            pass
    return fallback.timestamp()


_logins: dict[BrowserLoginSettings, BrowserLogin] = {}
_logins_lock = threading.Lock()


def get_browser_login(settings: BrowserLoginSettings) -> BrowserLogin:
    """Return the process-wide ``BrowserLogin`` for ``settings``."""
    with _logins_lock:
        login = _logins.get(settings)
        if login is None:
            login = _logins[settings] = BrowserLogin(settings, store=default_store())
        return login
