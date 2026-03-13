"""Database resource for connecting to PostgreSQL."""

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
    port: int
    username: str
    password: str
    db_name: str

    @property
    def connection_string(self) -> str:
        """Build a PostgreSQL connection string from the configured fields.

        Returns:
            A postgresql:// URI suitable for SQLAlchemy or Polars.
        """
        return (
            f"postgresql://{self.username}:{self.password}@{self.host}:{self.port}/{self.db_name}"
        )
