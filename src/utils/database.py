
"""DuckDB utilities for the NYC Taxi Lakehouse."""

import duckdb

from src.config import get_config
from src.utils.logger import get_logger

logger = get_logger(__name__)


class DuckDBClient:
    """DuckDB client configured for SeaweedFS S3 storage."""

    def __init__(self):
        self.conn = None

    def __enter__(self):
        """Context manager entry."""
        self.conn = self._create_connection()
        return self.conn

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Context manager exit."""
        if self.conn:
            self.conn.close()
            self.conn = None

    def _create_connection(self):
        """Create configured DuckDB connection."""

        conn = duckdb.connect(database=":memory:")

        try:
            conn.execute("INSTALL httpfs;")
            conn.execute("LOAD httpfs;")

            endpoint = get_config("s3", "endpoint")
            access_key = get_config("s3", "access_key")
            secret_key = get_config("s3", "secret_key")
            region = get_config("s3", "region", default="us-east-1")

            # Remove protocol and port from endpoint for DuckDB.
            endpoint = endpoint.replace("http://", "").replace("https://", "")

            conn.execute(f"SET s3_region = '{region}';")
            conn.execute(f"SET s3_access_key_id = '{access_key}';")
            conn.execute(f"SET s3_secret_access_key = '{secret_key}';")
            conn.execute(f"SET s3_endpoint = '{endpoint}';")
            conn.execute("SET s3_url_style = 'path';")
            conn.execute("SET s3_use_ssl = false;")

            logger.info("DuckDB connection configured for SeaweedFS")

            return conn

        except Exception:
            conn.close()
            logger.exception("Failed to configure DuckDB connection")
            raise
