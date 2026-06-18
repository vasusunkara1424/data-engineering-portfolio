"""
Loader module — loads transformed data into target PostgreSQL database.
Roles: ETL Developer, Data Integration Engineer
"""
import pandas as pd
import logging
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError

logger = logging.getLogger(__name__)


class PostgreSQLLoader:
    """Load DataFrames into PostgreSQL with upsert support."""

    def __init__(self, connection_string: str):
        self.engine = create_engine(connection_string, pool_size=5, max_overflow=10)

    def load(self, df: pd.DataFrame, table_name: str, schema: str = "public",
             if_exists: str = "append", chunksize: int = 1000) -> int:
        """
        Load DataFrame into target table.

        Args:
            df: Transformed DataFrame
            table_name: Target table name
            schema: Database schema (default: public)
            if_exists: 'append', 'replace', or 'fail'
            chunksize: Rows per batch insert

        Returns:
            Number of rows loaded
        """
        if df.empty:
            logger.warning(f"Empty DataFrame — skipping load to {schema}.{table_name}")
            return 0

        logger.info(f"Loading {len(df):,} rows into {schema}.{table_name} (mode={if_exists})")
        try:
            df.to_sql(
                name=table_name,
                con=self.engine,
                schema=schema,
                if_exists=if_exists,
                index=False,
                chunksize=chunksize,
                method="multi"
            )
            logger.info(f"Successfully loaded {len(df):,} rows into {schema}.{table_name}")
            return len(df)
        except SQLAlchemyError as e:
            logger.error(f"Database load failed: {e}")
            raise

    def upsert(self, df: pd.DataFrame, table_name: str, pk_columns: list,
               schema: str = "public") -> int:
        """
        Upsert (INSERT ... ON CONFLICT UPDATE) for incremental loads.

        Args:
            df: Transformed DataFrame
            table_name: Target table
            pk_columns: List of primary key columns for conflict detection
            schema: Database schema
        """
        if df.empty:
            return 0

        logger.info(f"Upserting {len(df):,} rows into {schema}.{table_name}")
        columns = df.columns.tolist()
        update_cols = [c for c in columns if c not in pk_columns]

        col_placeholders = ", ".join([f":{c}" for c in columns])
        col_names = ", ".join(columns)
        conflict_cols = ", ".join(pk_columns)
        update_set = ", ".join([f"{c} = EXCLUDED.{c}" for c in update_cols])

        upsert_sql = text(f"""
            INSERT INTO {schema}.{table_name} ({col_names})
            VALUES ({col_placeholders})
            ON CONFLICT ({conflict_cols})
            DO UPDATE SET {update_set}
        """)

        with self.engine.begin() as conn:
            records = df.to_dict(orient="records")
            conn.execute(upsert_sql, records)

        logger.info(f"Upsert complete for {schema}.{table_name}")
        return len(df)

    def run_post_load_validation(self, table_name: str, expected_count: int, schema: str = "public"):
        """Verify row count after load."""
        with self.engine.connect() as conn:
            result = conn.execute(text(f"SELECT COUNT(*) FROM {schema}.{table_name}"))
            actual_count = result.scalar()
        logger.info(f"Post-load validation: {schema}.{table_name} has {actual_count:,} rows (expected ~{expected_count:,})")
        return actual_count
