"""Database resource for connecting to PostgreSQL."""

from urllib.parse import quote

import dagster as dg


class DatabaseResource(dg.ConfigurableResource):
    """Configurable database connection resource.

    Attributes:
        host: Database hostname.
        port: Database port.
        username: Database username.
        password: Database password.
        db_name: Database name.
    """

    host: str
    port: int = 5432
    username: str
    password: str
    db_name: str

    @property
    def connection_string(self) -> str:
        """Build a PostgreSQL connection string from the configured fields.

        Returns:
            A postgresql:// URI suitable for SQLAlchemy or Polars.
        """
        encoded_username = quote(self.username, safe="")
        encoded_password = quote(self.password, safe="")
        encoded_db_name = quote(self.db_name, safe="")
        return (
            "postgresql://"
            f"{encoded_username}:{encoded_password}@"
            f"{self.host}:{self.port}/{encoded_db_name}"
        )
