"""
Extractor module — handles data extraction from multiple sources.
Roles: ETL Developer, Data Integration Engineer
"""
import pandas as pd
import requests
import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)


class CSVExtractor:
    """Extract data from CSV files."""

    def __init__(self, file_path: str):
        self.file_path = Path(file_path)

    def extract(self) -> pd.DataFrame:
        if not self.file_path.exists():
            raise FileNotFoundError(f"CSV file not found: {self.file_path}")
        logger.info(f"Extracting from CSV: {self.file_path}")
        df = pd.read_csv(self.file_path)
        logger.info(f"Extracted {len(df):,} rows from {self.file_path.name}")
        return df


class JSONExtractor:
    """Extract data from JSON files."""

    def __init__(self, file_path: str):
        self.file_path = Path(file_path)

    def extract(self) -> pd.DataFrame:
        if not self.file_path.exists():
            raise FileNotFoundError(f"JSON file not found: {self.file_path}")
        logger.info(f"Extracting from JSON: {self.file_path}")
        df = pd.read_json(self.file_path)
        logger.info(f"Extracted {len(df):,} rows from {self.file_path.name}")
        return df


class APIExtractor:
    """Extract data from a REST API endpoint."""

    def __init__(self, url: str, params: dict = None, headers: dict = None):
        self.url = url
        self.params = params or {}
        self.headers = headers or {"Content-Type": "application/json"}

    def extract(self, page_size: int = 100) -> pd.DataFrame:
        """Paginated API extraction."""
        all_records = []
        page = 1
        logger.info(f"Extracting from API: {self.url}")

        while True:
            self.params.update({"page": page, "page_size": page_size})
            response = requests.get(self.url, params=self.params, headers=self.headers, timeout=30)
            response.raise_for_status()

            data = response.json()
            records = data.get("results", data if isinstance(data, list) else [])
            if not records:
                break

            all_records.extend(records)
            logger.info(f"Fetched page {page} — {len(records)} records")

            if len(records) < page_size:
                break
            page += 1

        df = pd.DataFrame(all_records)
        logger.info(f"Total records extracted from API: {len(df):,}")
        return df


class DatabaseExtractor:
    """Extract data from a source database using SQL."""

    def __init__(self, connection_string: str):
        from sqlalchemy import create_engine
        self.engine = create_engine(connection_string)

    def extract(self, query: str) -> pd.DataFrame:
        logger.info("Extracting from source database")
        df = pd.read_sql(query, self.engine)
        logger.info(f"Extracted {len(df):,} rows from database")
        return df
