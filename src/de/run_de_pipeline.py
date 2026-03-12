"""
Run the full DE pipeline end-to-end.

Execution order:
1. Raw CSV -> Bronze snapshot
2. Bronze -> Silver customer-month base
3. Silver -> Gold customer-month base
4. Gold base -> Gold feature table
5. Gold base -> Gold label table
6. Features + labels -> Training mart
"""

from __future__ import annotations

from src.common.logging_utils import get_logger
from src.de.ingest_snapshot import main as ingest_snapshot_main
from src.de.build_silver_customer_month import main as build_silver_main
from src.de.build_gold_customer_base import main as build_gold_base_main
from src.de.build_feature_table import main as build_features_main
from src.de.build_labels import main as build_labels_main
from src.de.assemble_training_set import main as assemble_training_main


def main() -> None:
    logger = get_logger(__name__)

    logger.info("Starting full DE pipeline")

    logger.info("Step 1/6: Ingest raw snapshot to Bronze")
    ingest_snapshot_main()

    logger.info("Step 2/6: Build Silver customer-month base")
    build_silver_main()

    logger.info("Step 3/6: Build Gold customer-month base")
    build_gold_base_main()

    logger.info("Step 4/6: Build Gold feature table")
    build_features_main()

    logger.info("Step 5/6: Build Gold label table")
    build_labels_main()

    logger.info("Step 6/6: Assemble training mart")
    assemble_training_main()

    logger.info("Full DE pipeline completed successfully.")


if __name__ == "__main__":
    main()