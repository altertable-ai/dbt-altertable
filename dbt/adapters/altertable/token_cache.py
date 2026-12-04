"""Where the browser sign-in is kept between dbt commands, as dbt-snowflake keeps its SSO tokens.

- macOS and Windows: the OS keychain (Keychain, Credential Manager), through ``keyring``.
- Elsewhere: a JSON file that only the current user can read, in ``$XDG_CACHE_HOME/altertable``
  (``~/.cache/altertable`` by default). Linux keyrings (Secret Service) are rarely available
  where dbt runs: servers, containers, SSH sessions.

A cache that cannot be used costs a browser sign-in per dbt command, never a failed run.
"""

import json
import os
import stat
import sys
import threading
from pathlib import Path
from typing import Any, Protocol

from dbt.adapters.events.logging import AdapterLogger

logger = AdapterLogger("Altertable")

KEYRING_SERVICE = "dbt-altertable"
CACHE_FILE_NAME = "dbt-altertable.json"

_warned = False
_warned_lock = threading.Lock()


def _warn_uncached(reason: str) -> None:
    """Warn once per process that each dbt command will open the browser."""
    global _warned
    with _warned_lock:
        if _warned:
            return
        _warned = True
    logger.warning(
        f"The Altertable sign-in cannot be kept between dbt commands ({reason}), "
        "so each dbt command will open the browser to sign in."
    )


class SecretStore(Protocol):
    def get(self, key: str) -> str | None: ...
    def set(self, key: str, value: str) -> None: ...
    def delete(self, key: str) -> None: ...


class KeyringStore:
    """The OS keychain, through ``keyring``."""

    def __init__(self, keyring_module: Any) -> None:
        self._keyring = keyring_module

    def get(self, key: str) -> str | None:
        try:
            return self._keyring.get_password(KEYRING_SERVICE, key)
        except Exception as e:
            _warn_uncached(f"cannot read the OS keychain: {e}")
            return None

    def set(self, key: str, value: str) -> None:
        try:
            self._keyring.set_password(KEYRING_SERVICE, key, value)
        except Exception as e:
            _warn_uncached(f"cannot write to the OS keychain: {e}")

    def delete(self, key: str) -> None:
        try:
            self._keyring.delete_password(KEYRING_SERVICE, key)
        except Exception as e:
            # Nothing stored under that key is the usual reason.
            logger.debug(f"Could not delete the Altertable sign-in from the OS keychain: {e}")


class UnsafeCacheError(Exception):
    """The cache file or its folder could be read or replaced by another user."""


class FileStore:
    """A JSON object of entries in a file only the current user can read (mode 0600)."""

    _lock = threading.Lock()  # read-modify-write of the one file shared by every entry

    def __init__(self, directory: Path) -> None:
        self.directory = directory
        self.path = directory / CACHE_FILE_NAME

    def get(self, key: str) -> str | None:
        try:
            with self._lock:
                return self._read().get(key)
        except (OSError, UnsafeCacheError) as e:
            _warn_uncached(f"cannot read {self.path}: {e}")
            return None

    def set(self, key: str, value: str) -> None:
        self._update(key, value)

    def delete(self, key: str) -> None:
        self._update(key, None)

    def _update(self, key: str, value: str | None) -> None:
        try:
            with self._lock:
                self._ensure_directory()
                try:
                    entries = self._read()
                except UnsafeCacheError:
                    entries = {}  # replaced below by a file only this user can read
                if value is None:
                    if entries.pop(key, None) is None:
                        return
                else:
                    entries[key] = value
                self._write(entries)
        except (OSError, UnsafeCacheError) as e:
            _warn_uncached(f"cannot write {self.path}: {e}")

    def _read(self) -> dict[str, str]:
        try:
            st = os.stat(self.path)
        except FileNotFoundError:
            return {}
        _check_owned(st, self.path)
        if stat.S_IMODE(st.st_mode) & 0o077:
            raise UnsafeCacheError(
                f"{self.path} can be read by other users; run chmod 600 {self.path}"
            )
        try:
            entries = json.loads(self.path.read_text(encoding="utf-8"))
        except ValueError:
            return {}  # corrupt: start over
        if not isinstance(entries, dict):
            return {}
        return {str(k): v for k, v in entries.items() if isinstance(v, str)}

    def _ensure_directory(self) -> None:
        self.directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        st = os.stat(self.directory)
        _check_owned(st, self.directory)
        if stat.S_IMODE(st.st_mode) & 0o022:
            raise UnsafeCacheError(f"{self.directory} can be written by other users")

    def _write(self, entries: dict[str, str]) -> None:
        # Write a new file and move it into place: readers never see half of it, and the result
        # is 0600 even if an older file had wider permissions.
        temporary = self.path.with_name(f".{CACHE_FILE_NAME}.{os.getpid()}.tmp")
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(entries, f)
            os.replace(temporary, self.path)
        except BaseException:
            temporary.unlink(missing_ok=True)
            raise


def _check_owned(st: os.stat_result, path: Path) -> None:
    getuid = getattr(os, "getuid", None)
    if getuid is not None and st.st_uid != getuid():
        raise UnsafeCacheError(f"{path} belongs to another user")


def cache_directory() -> Path:
    xdg = os.environ.get("XDG_CACHE_HOME", "")
    # The XDG spec ignores relative paths.
    base = Path(xdg) if os.path.isabs(xdg) else Path.home() / ".cache"
    return base / "altertable"


def default_store(platform: str | None = None) -> SecretStore | None:
    """The store for this platform, or ``None`` when the sign-in can only last for the process."""
    platform = platform or sys.platform
    if platform in ("darwin", "win32"):
        try:
            import keyring
        except ImportError:
            _warn_uncached("the keyring package is not installed")
            return None
        return KeyringStore(keyring)
    try:
        return FileStore(cache_directory())
    except RuntimeError as e:  # Path.home() without a home directory
        _warn_uncached(str(e))
        return None
