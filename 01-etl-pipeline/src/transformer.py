"""
Transformer module — data cleaning, validation, and enrichment.
Roles: ETL Developer, Data Integration Engineer
"""
import pandas as pd
import numpy as np
import logging
from datetime import datetime

logger = logging.getLogger(__name__)


class SalesTransformer:
    """Transform and clean raw sales data."""

    REQUIRED_COLUMNS = ["order_id", "customer_id", "product_id", "quantity", "unit_price", "order_date"]

    def __init__(self, df: pd.DataFrame):
        self.df = df.copy()
        self._validate_schema()

    def _validate_schema(self):
        missing = [c for c in self.REQUIRED_COLUMNS if c not in self.df.columns]
        if missing:
            raise ValueError(f"Missing required columns: {missing}")
        logger.info("Schema validation passed")

    def clean_nulls(self) -> "SalesTransformer":
        """Drop rows where critical fields are null."""
        before = len(self.df)
        self.df.dropna(subset=["order_id", "customer_id", "unit_price"], inplace=True)
        # Fill optional nulls
        self.df["quantity"].fillna(1, inplace=True)
        after = len(self.df)
        logger.info(f"Dropped {before - after} rows with critical nulls")
        return self

    def clean_types(self) -> "SalesTransformer":
        """Enforce correct data types."""
        self.df["order_id"] = self.df["order_id"].astype(str).str.strip()
        self.df["customer_id"] = self.df["customer_id"].astype(str).str.strip()
        self.df["product_id"] = self.df["product_id"].astype(str).str.strip()
        self.df["quantity"] = pd.to_numeric(self.df["quantity"], errors="coerce").fillna(0).astype(int)
        self.df["unit_price"] = pd.to_numeric(self.df["unit_price"], errors="coerce")
        self.df["order_date"] = pd.to_datetime(self.df["order_date"], errors="coerce")
        logger.info("Data type coercion complete")
        return self

    def remove_duplicates(self) -> "SalesTransformer":
        """Remove duplicate order records."""
        before = len(self.df)
        self.df.drop_duplicates(subset=["order_id"], keep="last", inplace=True)
        after = len(self.df)
        logger.info(f"Removed {before - after} duplicate rows")
        return self

    def add_derived_columns(self) -> "SalesTransformer":
        """Enrich data with computed columns."""
        self.df["total_revenue"] = (self.df["quantity"] * self.df["unit_price"]).round(2)
        self.df["order_year"] = self.df["order_date"].dt.year
        self.df["order_month"] = self.df["order_date"].dt.month
        self.df["order_quarter"] = self.df["order_date"].dt.quarter
        self.df["is_high_value"] = self.df["total_revenue"] > 1000
        self.df["etl_loaded_at"] = datetime.utcnow()
        logger.info("Derived columns added: total_revenue, order_year, order_month, order_quarter, is_high_value")
        return self

    def filter_invalid_prices(self) -> "SalesTransformer":
        """Remove rows with negative or zero prices."""
        before = len(self.df)
        self.df = self.df[self.df["unit_price"] > 0]
        after = len(self.df)
        logger.info(f"Filtered {before - after} rows with invalid prices")
        return self

    def normalize_text(self) -> "SalesTransformer":
        """Standardize text fields."""
        if "customer_name" in self.df.columns:
            self.df["customer_name"] = self.df["customer_name"].str.strip().str.title()
        if "product_name" in self.df.columns:
            self.df["product_name"] = self.df["product_name"].str.strip().str.upper()
        return self

    def transform(self) -> pd.DataFrame:
        """Run all transformations in sequence."""
        logger.info("Starting transformation pipeline")
        result = (
            self.clean_nulls()
                .clean_types()
                .remove_duplicates()
                .filter_invalid_prices()
                .add_derived_columns()
                .normalize_text()
        )
        logger.info(f"Transformation complete. Output shape: {result.df.shape}")
        return result.df
