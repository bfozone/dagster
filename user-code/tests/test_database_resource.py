"""Tests for database resource helpers."""

from etl_pipelines.resources.database import DatabaseResource


def test_connection_string_url_encodes_credentials() -> None:
    """Reserved URI characters in credentials are percent-encoded."""
    resource = DatabaseResource(
        host="db.example.com",
        port=5432,
        username="svc@example.com",
        password="pa@ss:word",  # noqa: S106
        db_name="warehouse/reporting",
    )

    assert resource.connection_string == (
        "postgresql://svc%40example.com:pa%40ss%3Aword@db.example.com:5432/warehouse%2Freporting"
    )
