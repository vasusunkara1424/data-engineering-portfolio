"""
Main ETL Pipeline Orchestrator
Roles: ETL Developer, Data Pipeline Engineer, Data Integration Engineer

Usage:
    python src/pipeline.py
"""
import logging
import os
import sys
from pathlib import Path
from dotenv import load_dotenv

# Local imports
sys.path.insert(0, str(Path(__file__).parent))
from extractor import CSVExtractor
from transformer import SalesTransformer
from loader import PostgreSQLLoader

load_dotenv()

# --- Logging Setup ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    handlers=[
        logging.StreamHandler(),
        logging.FileHandler("etl_pipeline.log"),
    ],
)
logger = logging.getLogger("ETLPipeline")


def get_db_connection_string() -> str:
    return (
        f"postgresql://{os.getenv('DB_USER', 'postgres')}:"
        f"{os.getenv('DB_PASSWORD', 'password')}@"
        f"{os.getenv('DB_HOST', 'localhost')}:"
        f"{os.getenv('DB_PORT', '5432')}/"
        f"{os.getenv('DB_NAME', 'sales_db')}"
    )


def run_pipeline(source_file: str = "data/sample_sales.csv") -> dict:
    """
    Run the full ETL pipeline:
      1. Extract from CSV
      2. Transform & clean
      3. Load into PostgreSQL
    """
    logger.info("=" * 60)
    logger.info("ETL PIPELINE STARTED")
    logger.info("=" * 60)

    stats = {"extracted": 0, "transformed": 0, "loaded": 0, "errors": []}

    # EXTRACT
    try:
        extractor = CSVExtractor(source_file)
        raw_df = extractor.extract()
        stats["extracted"] = len(raw_df)
        logger.info(f"[EXTRACT] {stats['extracted']:,} rows extracted")
    except Exception as e:
        logger.error(f"[EXTRACT] Failed: {e}")
        stats["errors"].append(f"Extract: {e}")
        return stats

    # TRANSFORM
    try:
        transformer = SalesTransformer(raw_df)
        clean_df = transformer.transform()
        stats["transformed"] = len(clean_df)
        logger.info(f"[TRANSFORM] {stats['transformed']:,} rows after transformation")
    except Exception as e:
        logger.error(f"[TRANSFORM] Failed: {e}")
        stats["errors"].append(f"Transform: {e}")
        return stats

    # LOAD
    try:
        conn_str = get_db_connection_string()
        loader = PostgreSQLLoader(conn_str)
        stats["loaded"] = loader.upsert(
            df=clean_df,
            table_name="sales_fact",
            pk_columns=["order_id"],
            schema="public"
        )
        loader.run_post_load_validation("sales_fact", stats["loaded"])
        logger.info(f"[LOAD] {stats['loaded']:,} rows loaded into sales_fact")
    except Exception as e:
        logger.error(f"[LOAD] Failed: {e}")
        stats["errors"].append(f"Load: {e}")

    logger.info("=" * 60)
    logger.info(f"ETL PIPELINE COMPLETE | Extracted: {stats['extracted']:,} | "
                f"Transformed: {stats['transformed']:,} | Loaded: {stats['loaded']:,} | "
                f"Errors: {len(stats['errors'])}")
    logger.info("=" * 60)
    return stats


if __name__ == "__main__":
    source = sys.argv[1] if len(sys.argv) > 1 else "data/sample_sales.csv"
    result = run_pipeline(source)
    if result["errors"]:
        sys.exit(1)
