"""Unit tests for ETL pipeline."""
import pytest
import pandas as pd
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))
from transformer import SalesTransformer


@pytest.fixture
def sample_df():
    return pd.DataFrame({
        "order_id": ["ORD-001", "ORD-002", "ORD-001", "ORD-003"],
        "customer_id": ["CUST-1", "CUST-2", None, "CUST-3"],
        "product_id": ["PROD-A", "PROD-B", "PROD-A", "PROD-C"],
        "quantity": [2, 5, 2, None],
        "unit_price": [100.0, 50.0, 100.0, -10.0],
        "order_date": ["2024-01-01", "2024-01-02", "2024-01-01", "2024-01-03"],
        "customer_name": ["alice johnson", "Bob Smith", "alice johnson", "Carol White"],
        "product_name": ["laptop", "mouse", "laptop", "hub"],
    })


def test_drop_null_customer(sample_df):
    transformer = SalesTransformer(sample_df)
    result = transformer.clean_nulls().df
    assert result["customer_id"].isna().sum() == 0


def test_remove_duplicates(sample_df):
    transformer = SalesTransformer(sample_df)
    result = transformer.clean_nulls().remove_duplicates().df
    assert result["order_id"].nunique() == result["order_id"].count()


def test_filter_negative_prices(sample_df):
    transformer = SalesTransformer(sample_df)
    result = transformer.clean_nulls().clean_types().filter_invalid_prices().df
    assert (result["unit_price"] > 0).all()


def test_derived_columns(sample_df):
    transformer = SalesTransformer(sample_df)
    result = transformer.clean_nulls().clean_types().filter_invalid_prices().add_derived_columns().df
    assert "total_revenue" in result.columns
    assert "order_year" in result.columns
    assert "is_high_value" in result.columns


def test_normalize_text(sample_df):
    transformer = SalesTransformer(sample_df)
    result = transformer.clean_nulls().normalize_text().df
    assert result["customer_name"].iloc[0] == "Alice Johnson"


def test_full_transform_pipeline(sample_df):
    transformer = SalesTransformer(sample_df)
    result = transformer.transform()
    assert isinstance(result, pd.DataFrame)
    assert len(result) > 0
    assert "total_revenue" in result.columns
