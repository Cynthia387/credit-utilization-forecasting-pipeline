"""
Batch scoring script for customer-month utilization models.

This will:
- Load a trained model artifact
- Load a scoring dataset (future customer-month rows)
- Produce batch predictions and write them to Parquet or CSV

TODO: implement once the scoring use-cases and SLAs are defined.
"""

from __future__ import annotations

from src.common.logging_utils import get_logger


def main() -> None:
    logger = get_logger(__name__)
    logger.info("Batch scoring placeholder - not implemented yet.")


if __name__ == "__main__":
    main()

