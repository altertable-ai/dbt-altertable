from dataclasses import dataclass
from typing import Annotated, Literal

from altertable_flightsql import ComputeSize
from dbt.adapters.contracts.connection import Credentials
from dbt_common.exceptions import DbtRuntimeError
from mashumaro.jsonschema.annotations import Maximum, Minimum

from dbt.adapters.altertable.oauth import DEFAULT_CONTROL_PLANE_URL, BrowserLoginSettings

Authenticator = Literal["password", "externalbrowser"]


@dataclass(kw_only=True)
class AltertableCredentials(Credentials):
    authenticator: Authenticator = "password"
    username: str | None = None
    password: str | None = None
    database: str | None = None
    schema: str | None = None
    host: str = "flight.altertable.ai"
    port: Annotated[int, Minimum(0), Maximum(65535)] = 443
    tls: bool = True
    compute_size: ComputeSize | None = None
    # externalbrowser only: preselect the sign-in page, and check what was picked there.
    organization: str | None = None
    environment: str | None = None
    control_plane_url: str = DEFAULT_CONTROL_PLANE_URL

    _ALIASES = {"catalog": "database"}

    def __post_init__(self) -> None:
        if self.authenticator == "password" and (not self.username or not self.password):
            raise DbtRuntimeError(
                "lakehouse username and password are required "
                "unless authenticator is externalbrowser"
            )

    @property
    def type(self) -> str:
        return "altertable"

    @property
    def unique_field(self) -> str:
        return "host"

    @property
    def browser_login_settings(self) -> BrowserLoginSettings:
        return BrowserLoginSettings(
            control_plane_url=self.control_plane_url,
            organization=self.organization,
            environment=self.environment,
        )

    def _connection_keys(self) -> tuple[str, ...]:
        return (
            "authenticator",
            "username",
            "organization",
            "environment",
            "control_plane_url",
            "database",
            "schema",
            "host",
            "port",
            "tls",
            "compute_size",
        )
