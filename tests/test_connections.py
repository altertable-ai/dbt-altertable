from datetime import datetime
from decimal import Decimal
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from altertable_flightsql import ComputeSize
from altertable_flightsql.client import IngestTableMode
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.altertable.connections import (
    AltertableConnection,
    AltertableConnectionManager,
    _normalize_flight_sql_scalar,
    _split_to_message_size,
)
from dbt.adapters.altertable.credentials import AltertableCredentials


@pytest.fixture
def base_creds_kwargs():
    return dict(
        username="test-user",
        password="test-secret",
        database="altertable_test",
        schema="analytics",
        host="flight.test.local",
        port=15002,
        tls=False,
    )


@pytest.fixture
def mock_client_cls(mocker):
    cls_mock = mocker.patch("dbt.adapters.altertable.connections.altertable_flightsql.Client")
    cls_mock.return_value = MagicMock()
    return cls_mock


def test_connection_diagnostics_exclude_password(base_creds_kwargs):
    creds = AltertableCredentials(**base_creds_kwargs)

    diagnostics = dict(creds.connection_info())

    assert "password" not in diagnostics
    assert creds.password not in repr(diagnostics)
    assert diagnostics["host"] == creds.host


def test_connect_client_keeps_flight_session_unscoped(mock_client_cls, base_creds_kwargs):
    creds = AltertableCredentials(**base_creds_kwargs)

    AltertableConnectionManager._connect_client(creds)

    mock_client_cls.assert_called_once_with(
        username=base_creds_kwargs["username"],
        password=base_creds_kwargs["password"],
        catalog=None,
        schema=None,
        host=base_creds_kwargs["host"],
        port=base_creds_kwargs["port"],
        tls=base_creds_kwargs["tls"],
        compute_size=None,
    )
    mock_client_cls.return_value.query.assert_not_called()


def test_connect_client_passes_compute_size(mock_client_cls, base_creds_kwargs):
    creds = AltertableCredentials.from_dict(
        {"type": "altertable", **base_creds_kwargs, "compute_size": "XL"}
    )

    AltertableConnectionManager._connect_client(creds)

    assert mock_client_cls.call_args.kwargs["compute_size"] is ComputeSize.XL


def test_compute_size_accepts_multi_x_sizes(base_creds_kwargs):
    creds = AltertableCredentials.from_dict(
        {"type": "altertable", **base_creds_kwargs, "compute_size": "2XL"}
    )

    assert creds.compute_size is ComputeSize.XXL


def test_connect_client_creates_client_for_each_dbt_connection(mock_client_cls, base_creds_kwargs):
    creds = AltertableCredentials(**base_creds_kwargs)
    first_client = MagicMock()
    second_client = MagicMock()
    mock_client_cls.side_effect = [first_client, second_client]

    first_connection = AltertableConnectionManager._connect_client(creds)
    second_connection = AltertableConnectionManager._connect_client(creds)

    assert mock_client_cls.call_count == 2
    assert first_connection._client is first_client
    assert second_connection._client is second_client


def test_connect_client_factory_opens_a_new_session_with_same_kwargs(
    mock_client_cls, base_creds_kwargs
):
    creds = AltertableCredentials(**base_creds_kwargs)
    first_client = MagicMock()
    second_client = MagicMock()
    mock_client_cls.side_effect = [first_client, second_client]

    connection = AltertableConnectionManager._connect_client(creds)
    reopened = connection._connect()

    assert reopened is second_client
    assert mock_client_cls.call_args_list[0] == mock_client_cls.call_args_list[1]


SESSION_EXPIRED = pa.ArrowInvalid(
    "gRPC returned precondition failed error, with message: Session expired. Open a new session."
)


def test_begin_reopens_expired_session_and_retries():
    expired_client = MagicMock()
    expired_client.begin_transaction.side_effect = SESSION_EXPIRED
    new_client = MagicMock()
    conn = AltertableConnection(expired_client, connect=MagicMock(return_value=new_client))

    conn.begin()

    expired_client.close.assert_called_once_with()
    assert conn._client is new_client
    assert conn._transaction is new_client.begin_transaction.return_value


def test_begin_reopens_session_even_if_closing_the_expired_one_fails():
    expired_client = MagicMock()
    expired_client.begin_transaction.side_effect = SESSION_EXPIRED
    expired_client.close.side_effect = SESSION_EXPIRED
    new_client = MagicMock()
    conn = AltertableConnection(expired_client, connect=MagicMock(return_value=new_client))

    conn.begin()

    assert conn._transaction is new_client.begin_transaction.return_value


def test_begin_does_not_reconnect_on_other_errors():
    client = MagicMock()
    client.begin_transaction.side_effect = pa.ArrowInvalid("something else")
    connect = MagicMock()
    conn = AltertableConnection(client, connect=connect)

    with pytest.raises(pa.ArrowInvalid, match="something else"):
        conn.begin()

    connect.assert_not_called()


def test_begin_retries_expired_session_only_once():
    expired_client = MagicMock()
    expired_client.begin_transaction.side_effect = SESSION_EXPIRED
    still_expired_client = MagicMock()
    still_expired_client.begin_transaction.side_effect = SESSION_EXPIRED
    connect = MagicMock(return_value=still_expired_client)
    conn = AltertableConnection(expired_client, connect=connect)

    with pytest.raises(pa.ArrowInvalid, match="Session expired"):
        conn.begin()

    connect.assert_called_once_with()
    assert conn._transaction is None


def test_begin_without_connect_factory_raises_expired_session():
    client = MagicMock()
    client.begin_transaction.side_effect = SESSION_EXPIRED
    conn = AltertableConnection(client)

    with pytest.raises(pa.ArrowInvalid, match="Session expired"):
        conn.begin()


def test_rollback_on_expired_session_clears_transaction_and_reconnects():
    expired_client = MagicMock()
    expired_client.rollback_transaction.side_effect = SESSION_EXPIRED
    new_client = MagicMock()
    conn = AltertableConnection(expired_client, connect=MagicMock(return_value=new_client))
    conn._transaction = MagicMock()

    conn.rollback()

    assert conn._transaction is None
    assert conn._client is new_client


def test_rollback_failure_still_clears_transaction():
    client = MagicMock()
    client.rollback_transaction.side_effect = pa.ArrowInvalid("rollback failed")
    connect = MagicMock()
    conn = AltertableConnection(client, connect=connect)
    conn._transaction = MagicMock()

    with pytest.raises(pa.ArrowInvalid, match="rollback failed"):
        conn.rollback()

    assert conn._transaction is None
    connect.assert_not_called()

    conn.begin()
    assert conn._transaction is client.begin_transaction.return_value


def test_cursor_reconnect_updates_connection_client():
    expired_client = MagicMock()
    expired_client.query.side_effect = SESSION_EXPIRED
    new_client = MagicMock()
    new_client.query.return_value.read_all.return_value = pa.table({"x": [1]})
    conn = AltertableConnection(expired_client, connect=MagicMock(return_value=new_client))

    conn.cursor().execute("select 1")

    assert conn._client is new_client


def test_altertable_connection_close_closes_underlying_client():
    mock_client = MagicMock()
    conn = AltertableConnection(mock_client)

    conn.close()

    mock_client.close.assert_called_once_with()


def test_altertable_connection_close_does_not_interrupt_dbt_cleanup(mocker):
    mock_client = MagicMock()
    mock_client.close.side_effect = RuntimeError("close session failed")
    warning = mocker.patch("dbt.adapters.altertable.connections.logger.warning")
    conn = AltertableConnection(mock_client)

    conn.close()

    warning.assert_called_once_with("Failed to close Flight session: close session failed")


def test_exception_handler_logs_exception_and_rolls_back(mocker):
    manager = MagicMock(spec=AltertableConnectionManager)
    log_exception = mocker.patch("dbt.adapters.altertable.connections.logger.exception")

    with (
        pytest.raises(DbtRuntimeError, match="query failed") as exc_info,
        AltertableConnectionManager.exception_handler(manager, "select broken"),
    ):
        raise ValueError("query failed")

    log_exception.assert_called_once_with("Error executing SQL (ValueError): query failed")
    manager.rollback_if_open.assert_called_once_with()
    assert isinstance(exc_info.value.__cause__, ValueError)


def test_data_type_code_to_name_maps_arrow_types() -> None:
    assert AltertableConnectionManager.data_type_code_to_name(pa.int64()) == "BIGINT"
    assert AltertableConnectionManager.data_type_code_to_name(pa.uint16()) == "INTEGER"
    assert AltertableConnectionManager.data_type_code_to_name(pa.uint32()) == "BIGINT"
    assert AltertableConnectionManager.data_type_code_to_name(pa.uint64()) == "UBIGINT"
    assert (
        AltertableConnectionManager.data_type_code_to_name(pa.decimal128(18, 4)) == "DECIMAL(18, 4)"
    )
    assert AltertableConnectionManager.data_type_code_to_name(pa.string()) == "VARCHAR"


def test_normalize_flight_sql_scalar_preserves_fractional_decimal() -> None:
    value = Decimal("12345678901234567890.123456789")

    assert _normalize_flight_sql_scalar(value) == value


def test_normalize_flight_sql_scalar_converts_integral_decimal() -> None:
    assert _normalize_flight_sql_scalar(Decimal("42")) == 42


def test_normalize_flight_sql_scalar_preserves_datetime_microseconds() -> None:
    value = datetime(2024, 1, 1, 0, 0, 0, 123456)

    assert _normalize_flight_sql_scalar(value) == "2024-01-01 00:00:00.123456"


def test_catalog_alias_maps_to_database():
    creds = AltertableCredentials.from_dict(
        {
            "type": "altertable",
            "username": "test-user",
            "password": "test-secret",
            "catalog": "altertable_test",
            "schema": "analytics",
            "host": "flight.test.local",
            "port": 15002,
            "tls": False,
        }
    )

    assert creds.database == "altertable_test"


def test_split_to_message_size_keeps_every_row_and_bounds_each_batch():
    table = pa.table({"payload": ["x" * 800] * 10 + [""] * 70})

    parts = [p for batch in table.to_batches() for p in _split_to_message_size(batch, 1000)]

    assert pa.Table.from_batches(parts, schema=table.schema) == table
    assert all(part.nbytes <= 1000 or part.num_rows == 1 for part in parts)


def test_ingest_joins_the_open_transaction():
    client = MagicMock()
    conn = AltertableConnection(client)
    conn.begin()
    table = pa.table({"id": [1]})

    conn.ingest(table, "memory", "main", "orders")

    client.ingest.assert_called_once_with(
        table_name="orders",
        schema_name="main",
        catalog_name="memory",
        schema=table.schema,
        mode=IngestTableMode.CREATE,
        transaction=client.begin_transaction.return_value,
    )


def test_ingest_of_an_empty_table_still_sends_a_batch():
    client = MagicMock()
    writer = client.ingest.return_value.__enter__.return_value
    table = pa.table({"id": pa.array([], pa.int64())})

    AltertableConnection(client).ingest(table, "memory", "main", "orders")

    (batch,) = writer.write_batch.call_args.args
    assert batch.schema == table.schema
    assert batch.num_rows == 0


@pytest.fixture
def browser_creds_kwargs():
    return dict(
        authenticator="externalbrowser",
        organization="acme",
        environment="production",
        database="altertable_test",
        schema="analytics",
        host="flight.test.local",
        port=15002,
        tls=False,
    )


@pytest.fixture
def browser_login(mocker):
    login = MagicMock()
    login.lakehouse_credentials.return_value = ("lh-user", "lh-secret")
    get = mocker.patch("dbt.adapters.altertable.connections.get_browser_login", return_value=login)
    return get, login


def test_password_authenticator_requires_username_and_password():
    with pytest.raises(DbtRuntimeError, match="username and password are required"):
        AltertableCredentials.from_dict(
            {"type": "altertable", "database": "db", "schema": "s", "username": "u"}
        )


def test_externalbrowser_credentials_need_no_username(browser_creds_kwargs):
    creds = AltertableCredentials.from_dict({"type": "altertable", **browser_creds_kwargs})

    diagnostics = dict(creds.connection_info())

    assert creds.username is None
    assert diagnostics["authenticator"] == "externalbrowser"
    assert diagnostics["organization"] == "acme"
    assert diagnostics["environment"] == "production"
    assert "username" not in diagnostics


def test_unknown_authenticator_is_rejected(base_creds_kwargs):
    from dbt_common.dataclass_schema import ValidationError

    with pytest.raises(ValidationError):
        AltertableCredentials.validate(
            {"type": "altertable", **base_creds_kwargs, "authenticator": "sso"}
        )


def test_connect_client_uses_the_browser_login_credential(
    mock_client_cls, browser_login, browser_creds_kwargs
):
    get, _ = browser_login
    creds = AltertableCredentials(**browser_creds_kwargs)

    AltertableConnectionManager._connect_client(creds)

    get.assert_called_once_with(creds.browser_login_settings)
    assert creds.browser_login_settings.organization == "acme"
    kwargs = mock_client_cls.call_args.kwargs
    assert (kwargs["username"], kwargs["password"]) == ("lh-user", "lh-secret")


def test_connect_client_replaces_a_rejected_browser_login_credential(
    mock_client_cls, browser_login, browser_creds_kwargs
):
    import pyarrow.flight as flight

    _, login = browser_login
    login.lakehouse_credentials.side_effect = [("old", "pw-old"), ("new", "pw-new")]
    replacement = MagicMock()
    mock_client_cls.side_effect = [flight.FlightUnauthenticatedError("expired"), replacement]

    connection = AltertableConnectionManager._connect_client(
        AltertableCredentials(**browser_creds_kwargs)
    )

    login.invalidate_lakehouse_credentials.assert_called_once_with("old")
    assert mock_client_cls.call_args.kwargs["username"] == "new"
    assert connection._client is replacement


def test_open_fails_without_retrying_a_failed_browser_login(
    mock_client_cls, browser_login, browser_creds_kwargs
):
    from dbt.adapters.contracts.connection import Connection, ConnectionState
    from dbt.adapters.exceptions import FailedToConnectError

    _, login = browser_login
    login.lakehouse_credentials.side_effect = DbtRuntimeError("Timed out waiting")
    connection = Connection(
        type="altertable",
        name="test",
        state=ConnectionState.INIT,
        credentials=AltertableCredentials(**browser_creds_kwargs),
    )

    with pytest.raises(FailedToConnectError, match="Timed out waiting"):
        AltertableConnectionManager.open(connection)

    assert login.lakehouse_credentials.call_count == 1
    assert connection.state == ConnectionState.FAIL
    mock_client_cls.assert_not_called()
