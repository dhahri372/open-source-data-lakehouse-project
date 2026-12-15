
"""Base processor implementing shared logic for all data layers."""

from abc import ABC, abstractmethod
from typing import Dict, Any, Optional

from src.utils.storage import StorageClient
from src.utils.logger import get_logger
from src.config import get_config


class BaseProcessor(ABC):
    """
    Abstract base class for all Lakehouse processors.
    Provides shared storage, logging and error handling.
    """

    def __init__(self):
        self.storage = StorageClient()
        self.logger = get_logger(self.__class__.__name__)

        self._validate_config()

        self.logger.info(
            f"Initialized {self.__class__.__name__}"
        )

    @abstractmethod
    def _validate_config(self) -> None:
        """Validate processor-specific configuration."""
        pass

    @abstractmethod
    def process(self, **kwargs) -> Dict[str, Any]:
        """Execute the processor."""
        pass

    def _track_metrics(
        self,
        layer: str,
        table: str,
        count: int,
        additional_labels: Optional[Dict[str, str]] = None
    ) -> None:
        """Track processing metrics when enabled."""

        if not get_config(
            "observability",
            "metrics_enabled",
            default=False
        ):
            return

        try:
            from src.utils.metrics import track_records, push_metrics

            track_records(
                layer=layer,
                table=table,
                count=count
            )

            grouping_key = {
                "layer": layer,
                "table": table
            }

            if additional_labels:
                grouping_key.update(additional_labels)

            push_metrics(grouping_key=grouping_key)

            self.logger.info(
                f"Tracked {count} records for {layer}/{table}"
            )

        except Exception as e:
            self.logger.warning(
                f"Metrics tracking failed: {e}"
            )

    def _handle_error(
        self,
        error: Exception,
        context: str
    ) -> None:
        """Handle and log processor errors."""

        self.logger.error(
            f"Error in {context}: "
            f"{type(error).__name__}: {error}",
            exc_info=True
        )

        raise error

    def _get_bucket(self, layer: str) -> str:
        """Get bucket name for a specific layer."""

        bucket = get_config(
            "storage",
            f"{layer}_bucket"
        )

        if not bucket:
            raise ValueError(
                f"Bucket not configured for layer: {layer}"
            )

        return bucket

