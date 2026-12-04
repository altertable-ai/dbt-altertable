import os
import stat
import sys
from pathlib import Path

import pytest

from dbt.adapters.altertable import token_cache
from dbt.adapters.altertable.token_cache import (
    CACHE_FILE_NAME,
    KEYRING_SERVICE,
    FileStore,
    KeyringStore,
    cache_directory,
    default_store,
)

posix_only = pytest.mark.skipif(sys.platform == "win32", reason="POSIX permissions")


@pytest.fixture(autouse=True)
def warnings(mocker):
    """Collect the 'cannot be kept' warnings, and reset the once-per-process flag."""
    mocker.patch.object(token_cache, "_warned", False)
    return mocker.patch.object(token_cache.logger, "warning")


def mode(path: Path) -> int:
    return stat.S_IMODE(os.stat(path).st_mode)


@posix_only
def test_file_store_round_trip_in_a_private_file(tmp_path, warnings):
    store = FileStore(tmp_path / "altertable")

    store.set("a", "1")
    store.set("b", "2")
    store.delete("a")

    assert store.get("a") is None
    assert store.get("b") == "2"
    assert FileStore(tmp_path / "altertable").get("b") == "2"
    assert mode(tmp_path / "altertable") == 0o700
    assert mode(tmp_path / "altertable" / CACHE_FILE_NAME) == 0o600
    assert [p.name for p in (tmp_path / "altertable").iterdir()] == [CACHE_FILE_NAME]
    warnings.assert_not_called()


def test_file_store_without_a_file_has_nothing(tmp_path, warnings):
    store = FileStore(tmp_path / "missing")

    assert store.get("a") is None
    store.delete("a")

    assert not (tmp_path / "missing" / CACHE_FILE_NAME).exists()
    warnings.assert_not_called()


@posix_only
def test_file_store_ignores_a_file_other_users_can_read_then_replaces_it(tmp_path, warnings):
    store = FileStore(tmp_path)
    store.set("a", "1")
    os.chmod(store.path, 0o644)

    assert store.get("a") is None
    assert "can be read by other users" in warnings.call_args.args[0]

    store.set("b", "2")
    assert mode(store.path) == 0o600
    assert store.get("a") is None
    assert store.get("b") == "2"


@posix_only
def test_file_store_refuses_a_folder_other_users_can_write(tmp_path, warnings):
    os.chmod(tmp_path, 0o777)
    store = FileStore(tmp_path)

    store.set("a", "1")

    assert not store.path.exists()
    assert "can be written by other users" in warnings.call_args.args[0]


@posix_only
def test_file_store_refuses_a_file_owned_by_another_user(tmp_path, mocker, warnings):
    store = FileStore(tmp_path)
    store.set("a", "1")
    mocker.patch.object(token_cache.os, "getuid", return_value=os.getuid() + 1)

    assert store.get("a") is None
    assert "belongs to another user" in warnings.call_args.args[0]


def test_file_store_starts_over_from_a_corrupt_file(tmp_path, warnings):
    store = FileStore(tmp_path)
    store.set("a", "1")
    store.path.write_text("{not json")

    assert store.get("a") is None
    store.set("b", "2")
    assert store.get("b") == "2"
    warnings.assert_not_called()


def test_warns_only_once_per_process(tmp_path, warnings):
    store = FileStore(tmp_path / "file-not-dir")
    (tmp_path / "file-not-dir").write_text("")  # mkdir fails

    store.set("a", "1")
    store.set("b", "2")

    warnings.assert_called_once()
    assert "each dbt command will open the browser" in warnings.call_args.args[0]


class FakeKeyring:
    def __init__(self, fail: bool = False) -> None:
        self.values: dict[tuple[str, str], str] = {}
        self.fail = fail

    def get_password(self, service, key):
        if self.fail:
            raise RuntimeError("no keychain")
        return self.values.get((service, key))

    def set_password(self, service, key, value):
        if self.fail:
            raise RuntimeError("no keychain")
        self.values[(service, key)] = value

    def delete_password(self, service, key):
        if (service, key) not in self.values:
            raise RuntimeError("not found")
        del self.values[(service, key)]


def test_keyring_store_round_trip(warnings):
    backend = FakeKeyring()
    store = KeyringStore(backend)

    store.set("a", "1")
    assert backend.values == {(KEYRING_SERVICE, "a"): "1"}
    assert store.get("a") == "1"
    store.delete("a")
    store.delete("a")  # already gone: not worth a warning

    assert store.get("a") is None
    warnings.assert_not_called()


def test_keyring_store_failures_only_cost_a_sign_in(warnings):
    store = KeyringStore(FakeKeyring(fail=True))

    store.set("a", "1")
    assert store.get("a") is None

    warnings.assert_called_once()
    assert "OS keychain" in warnings.call_args.args[0]


@pytest.mark.parametrize("platform", ["darwin", "win32"])
def test_default_store_uses_the_keychain_on_macos_and_windows(platform, mocker, warnings):
    # keyring is only installed on macOS and Windows, and CI runs on Linux.
    mocker.patch.dict(sys.modules, {"keyring": FakeKeyring()})

    assert isinstance(default_store(platform), KeyringStore)
    warnings.assert_not_called()


def test_default_store_warns_without_keyring(mocker, warnings):
    mocker.patch.dict(sys.modules, {"keyring": None})  # makes `import keyring` fail

    assert default_store("darwin") is None
    assert "keyring package is not installed" in warnings.call_args.args[0]


def test_default_store_uses_a_file_elsewhere(tmp_path, monkeypatch):
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))

    store = default_store("linux")

    assert isinstance(store, FileStore)
    assert store.path == tmp_path / "altertable" / CACHE_FILE_NAME


def test_cache_directory_ignores_a_relative_xdg_cache_home(monkeypatch):
    monkeypatch.setenv("XDG_CACHE_HOME", "relative/cache")

    assert cache_directory() == Path.home() / ".cache" / "altertable"
