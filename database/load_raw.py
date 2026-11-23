"""
Load each domain's latest processed parquet from GCS into BigQuery, unchanged.

Tables land in the raw dataset (settings.yaml: bigquery.raw_dataset) as
raw_<domain>, where dbt reads them as sources. Each table is replaced by a
BigQuery load job reading the GCS file directly:

  - WRITE_TRUNCATE replaces the rows and the schema with the file's, so the
    raw table always mirrors the latest processed parquet exactly.
  - A load job is atomic: if it fails, the previous table stays as it was.
  - Load jobs from Cloud Storage are free. The bucket and the dataset must
    be in the same location (both us-central1).

Each successful load appends one row to <raw_dataset>.load_log, so dbt can
tell when each domain was last loaded and from which file.

During the dbt transition this runs alongside database/build_db.py, which
still maintains aiccon_data. See docs/decisions.md (2026-11-16).

Usage:
    python -m database.load_raw
    python -m database.load_raw --domain labour
"""
from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone

from google.cloud import bigquery, storage

from ingestion.loaders.base_loader import get_logger, load_config, processed_gcs_prefix

logger = get_logger("database.load_raw")

LOAD_LOG_TABLE = "load_log"
LOAD_LOG_SCHEMA = [
    bigquery.SchemaField("domain",      "STRING",    mode="REQUIRED"),
    bigquery.SchemaField("table_name",  "STRING",    mode="REQUIRED"),
    bigquery.SchemaField("source_uri",  "STRING",    mode="REQUIRED"),
    bigquery.SchemaField("rows_loaded", "INTEGER",   mode="REQUIRED"),
    bigquery.SchemaField("loaded_at",   "TIMESTAMP", mode="REQUIRED"),
]


def _latest_processed_uri(config: dict, domain: str) -> str | None:
    """Return the gs:// URI of the domain's most recent processed parquet, or None.

    Files are named <domain>_<YYYY-MM>.parquet, so the alphabetically last
    name is the most recent month.
    """
    bucket = config["gcs"]["bucket"]
    prefix = processed_gcs_prefix(config, domain)[len(f"gs://{bucket}/"):]
    names = sorted(
        b.name for b in storage.Client().list_blobs(bucket, prefix=prefix)
        if b.name.endswith(".parquet")
    )
    return f"gs://{bucket}/{names[-1]}" if names else None


def _ensure_raw_dataset(client: bigquery.Client, config: dict) -> str:
    """Create the raw dataset if it does not exist yet; return its full ID."""
    dataset_id = f"{config['bigquery']['project']}.{config['bigquery']['raw_dataset']}"
    dataset = bigquery.Dataset(dataset_id)
    dataset.location = config["bigquery"]["location"]
    client.create_dataset(dataset, exists_ok=True)
    return dataset_id


def _load_domain(client: bigquery.Client, dataset_id: str, domain: str, uri: str) -> int:
    """Replace raw_<domain> with the contents of one parquet file; return rows loaded."""
    job = client.load_table_from_uri(
        uri,
        f"{dataset_id}.raw_{domain}",
        job_config=bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        ),
    )
    job.result()  # waits for the job; raises if it failed
    return job.output_rows


def _append_load_log(client: bigquery.Client, dataset_id: str, rows: list[dict]) -> None:
    """Append rows to load_log with a load job.

    A load job rather than insert_rows_json: load jobs are free, whereas
    streaming inserts are a billed operation.
    """
    job = client.load_table_from_json(
        rows,
        f"{dataset_id}.{LOAD_LOG_TABLE}",
        job_config=bigquery.LoadJobConfig(
            schema=LOAD_LOG_SCHEMA,
            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        ),
    )
    job.result()


def load_raw(
    domains: list[str] | None = None,
    config: dict | None = None,
) -> dict[str, dict]:
    """Load the latest processed parquet of each domain into its raw table.

    Returns {domain: {"status": "success" | "skipped" | "error", "rows": n, ...}}.
    A failed domain does not stop the others, so callers must check this.
    """
    cfg = config or load_config()
    client = bigquery.Client(
        project=cfg["bigquery"]["project"],
        location=cfg["bigquery"]["location"],
    )
    dataset_id = _ensure_raw_dataset(client, cfg)

    enabled = [d for d, s in cfg.get("domains", {}).items() if s.get("enabled", False)]
    to_load = [d for d in domains if d in enabled] if domains else enabled
    logger.info(f"Raw load into {dataset_id}. Domains: {to_load}")

    results: dict[str, dict] = {}
    log_rows: list[dict] = []
    for domain in to_load:
        uri = _latest_processed_uri(cfg, domain)
        if uri is None:
            logger.warning(f"{domain}: no processed parquet found; raw table left unchanged")
            results[domain] = {"status": "skipped", "rows": 0}
            continue
        try:
            n_rows = _load_domain(client, dataset_id, domain, uri)
        except Exception as e:
            logger.error(f"{domain}: raw load failed: {e}", exc_info=True)
            results[domain] = {"status": "error", "rows": 0, "uri": uri, "error": str(e)}
            continue
        logger.info(f"{domain}: {n_rows:,} rows from {uri} into raw_{domain}")
        results[domain] = {"status": "success", "rows": n_rows, "uri": uri}
        log_rows.append({
            "domain":      domain,
            "table_name":  f"raw_{domain}",
            "source_uri":  uri,
            "rows_loaded": n_rows,
            "loaded_at":   datetime.now(timezone.utc).isoformat(),
        })

    if log_rows:
        _append_load_log(client, dataset_id, log_rows)
    return results


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Load processed parquet from GCS into the BigQuery raw dataset."
    )
    parser.add_argument(
        "--domain", action="append",
        help="Domain to load; repeat for several. Default: all enabled domains.",
    )
    args = parser.parse_args()
    results = load_raw(domains=args.domain)
    return 1 if any(r["status"] == "error" for r in results.values()) else 0


if __name__ == "__main__":
    sys.exit(main())