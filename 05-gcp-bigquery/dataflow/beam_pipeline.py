"""
Apache Beam Pipeline — GCS to BigQuery
Roles: GCP Data Engineer, Cloud Data Engineer

Reads CSV from GCS, transforms, writes to BigQuery partitioned table.
Run locally:  python beam_pipeline.py --runner=DirectRunner
Run on GCP:   python beam_pipeline.py --runner=DataflowRunner --project=... --region=...
"""
import apache_beam as beam
from apache_beam.options.pipeline_options import PipelineOptions, StandardOptions, GoogleCloudOptions, SetupOptions
from apache_beam.io.gcp.bigquery import WriteToBigQuery, BigQueryDisposition
import argparse
import csv
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

# BigQuery table schema
BQ_SCHEMA = {
    "fields": [
        {"name": "order_id",       "type": "STRING",    "mode": "REQUIRED"},
        {"name": "customer_id",    "type": "STRING",    "mode": "REQUIRED"},
        {"name": "product_id",     "type": "STRING",    "mode": "NULLABLE"},
        {"name": "quantity",       "type": "INTEGER",   "mode": "NULLABLE"},
        {"name": "unit_price",     "type": "FLOAT64",   "mode": "NULLABLE"},
        {"name": "total_revenue",  "type": "FLOAT64",   "mode": "NULLABLE"},
        {"name": "order_date",     "type": "DATE",      "mode": "NULLABLE"},
        {"name": "category",       "type": "STRING",    "mode": "NULLABLE"},
        {"name": "region",         "type": "STRING",    "mode": "NULLABLE"},
        {"name": "etl_loaded_at",  "type": "TIMESTAMP", "mode": "NULLABLE"},
    ]
}


class ParseCSVRow(beam.DoFn):
    """Parse a CSV line into a dict, skip header."""

    def __init__(self):
        self.header_skipped = False

    def process(self, element):
        if not self.header_skipped:
            self.header_skipped = True
            return  # Skip header row

        try:
            reader = csv.DictReader(
                [element],
                fieldnames=["order_id", "customer_id", "product_id", "quantity",
                            "unit_price", "order_date", "category", "region"]
            )
            row = next(reader)
            yield row
        except Exception as e:
            logger.warning(f"Failed to parse row: {element} | Error: {e}")


class ValidateAndEnrich(beam.DoFn):
    """Validate fields and enrich with computed columns."""

    def process(self, element):
        try:
            order_id    = element.get("order_id", "").strip()
            customer_id = element.get("customer_id", "").strip()
            quantity    = int(element.get("quantity", 0) or 0)
            unit_price  = float(element.get("unit_price", 0) or 0)

            if not order_id or not customer_id:
                beam.metrics.Metrics.counter("pipeline", "skipped_null_keys").inc()
                return
            if quantity <= 0 or unit_price <= 0:
                beam.metrics.Metrics.counter("pipeline", "skipped_invalid_values").inc()
                return

            enriched = {
                "order_id":       order_id,
                "customer_id":    customer_id,
                "product_id":     element.get("product_id", "").strip(),
                "quantity":       quantity,
                "unit_price":     round(unit_price, 2),
                "total_revenue":  round(quantity * unit_price, 2),
                "order_date":     element.get("order_date", "").strip(),
                "category":       element.get("category", "UNKNOWN").strip().upper(),
                "region":         element.get("region", "UNKNOWN").strip().upper(),
                "etl_loaded_at":  datetime.utcnow().isoformat() + "Z",
            }
            beam.metrics.Metrics.counter("pipeline", "processed_records").inc()
            yield enriched

        except Exception as e:
            logger.warning(f"Enrichment failed for element: {element} | {e}")
            beam.metrics.Metrics.counter("pipeline", "enrichment_errors").inc()


def build_pipeline_options(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--input",       required=True, help="GCS input path, e.g. gs://bucket/raw/*.csv")
    parser.add_argument("--output_table", required=True, help="BigQuery table: project:dataset.table")
    parser.add_argument("--runner",      default="DirectRunner")
    known_args, pipeline_args = parser.parse_known_args(argv)

    options = PipelineOptions(pipeline_args)
    options.view_as(SetupOptions).save_main_session = True
    if known_args.runner == "DataflowRunner":
        gcloud_opts = options.view_as(GoogleCloudOptions)
        if not gcloud_opts.job_name:
            gcloud_opts.job_name = f"sales-etl-{datetime.utcnow().strftime('%Y%m%d-%H%M%S')}"

    return known_args, options


def run(argv=None):
    known_args, options = build_pipeline_options(argv)

    with beam.Pipeline(options=options) as p:
        (
            p
            | "Read CSV from GCS"    >> beam.io.ReadFromText(known_args.input)
            | "Parse CSV Rows"       >> beam.ParDo(ParseCSVRow())
            | "Validate & Enrich"    >> beam.ParDo(ValidateAndEnrich())
            | "Write to BigQuery"    >> WriteToBigQuery(
                table=known_args.output_table,
                schema=BQ_SCHEMA,
                write_disposition=BigQueryDisposition.WRITE_APPEND,
                create_disposition=BigQueryDisposition.CREATE_IF_NEEDED,
                additional_bq_parameters={
                    "timePartitioning": {"type": "DAY", "field": "order_date"},
                    "clustering":       {"fields": ["category", "region"]},
                }
            )
        )

    logger.info("Pipeline complete")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
