"""
processing/integrate/merge_labour.py

Stacks the labour datasets from ISTAT and Eurostat into one processed parquet
file, losslessly: every dimension is kept, nothing is de-duplicated, and
processing fails if two rows of a dataset share every dimension. The rules
are in processing/integrate/common.py; this module declares what the labour
domain contains.

ISTAT datasets (Rilevazione sulle Forze di Lavoro, RFL):

    Labour force:
        150_873_DF_DCCV_FORZLVMENS1_1   labour force 15+ (thousands), monthly,
                                         by sex and age, raw data (ADJUSTMENT=N,
                                         filtered at ingestion), national only.
                                         Every published edition of each month
                                         is kept (column edition); dbt keeps
                                         the latest.

    NEETs:
        172_931_DF_DCCV_NEET1_11        NEET rate 15-34, by sex, age and region (NUTS2)
        172_931_DF_DCCV_NEET1_9         NEET rate 15-34, by sex, age and citizenship,
                                         macro-areas only

    Inactivity rate:
        152_913_DF_DCCV_TAXINATT1_5     inactivity rate, by sex, age and province (NUTS3)

    Unemployment rate:
        151_914_DF_DCCV_TAXDISOCCU1_8   unemployment rate, by sex, age and province (NUTS3)
        151_914_DF_DCCV_TAXDISOCCU1_6   unemployment rate, by sex, age and education (NUTS2)
        151_914_DF_DCCV_TAXDISOCCU1_5   unemployment rate, by sex and detailed age (NUTS2)

    Employment rate:
        150_915_DF_DCCV_TAXOCCU1_5      employment rate, by sex, age and province (NUTS3)

    Several of these publish the same cell: the three TAXDISOCCU flows share
    their regional and national totals, and the two NEET flows their totals by
    sex and age (21 December 2026: identical values in every shared cell).
    All are kept; dbt chooses the dataset for each mart.

Eurostat datasets (LFS regional and national):

    lfsa_egan22d        employed persons by NACE two-digit activity, sex and age
                        (national level, all EU countries)
    lfst_r_lfu3rt       unemployment rate by sex, age and educational attainment
    lfst_r_lfur2gan     unemployment rate by sex, age and citizenship
    lfst_r_lfe2emprtn   employment rate by sex, education and citizenship

Output written to:
    GCS: aiccon-data/processed/labour/labour_<YYYY-MM>.parquet
"""

from __future__ import annotations

import sys
from datetime import datetime
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from ingestion.loaders.base_loader import get_logger, load_config
from processing.integrate.common import DomainSpec, merge_domain

logger = get_logger("merge.labour")

DOMAIN = "labour"

# Dataset code -> description. The keys are also the datasets the digest
# expects (genai/facts.py) and the lists in dbt/models/intermediate/
# _intermediate.yml; update them together.
ISTAT_DATASET_META: dict[str, str] = {
    "150_873_DF_DCCV_FORZLVMENS1_1": "Labour force, monthly, every edition",
    "172_931_DF_DCCV_NEET1_11":      "NEET rate, regions",
    "172_931_DF_DCCV_NEET1_9":       "NEET rate by citizenship, macro-areas",
    "152_913_DF_DCCV_TAXINATT1_5":   "Inactivity rate, provinces",
    "151_914_DF_DCCV_TAXDISOCCU1_8": "Unemployment rate, provinces",
    "151_914_DF_DCCV_TAXDISOCCU1_6": "Unemployment rate by education, regions",
    "151_914_DF_DCCV_TAXDISOCCU1_5": "Unemployment rate by detailed age, regions",
    "150_915_DF_DCCV_TAXOCCU1_5":    "Employment rate, provinces",
}

EUROSTAT_DATASET_META: dict[str, str] = {
    "lfsa_egan22d":      "Employed persons by NACE division, national",
    "lfst_r_lfu3rt":     "Unemployment rate by education, NUTS 2",
    "lfst_r_lfur2gan":   "Unemployment rate by citizenship, NUTS 2",
    "lfst_r_lfe2emprtn": "Employment rate by education and citizenship, NUTS 2",
}

SPEC = DomainSpec(
    domain=DOMAIN,
    istat_datasets=ISTAT_DATASET_META,
    eurostat_datasets=EUROSTAT_DATASET_META,
    dimensions=[
        "data_type",              # ISTAT DATA_TYPE (one per labour flow in December 2026)
        "measure",                # Eurostat unit (THS_PER, PC)
        "edition",                # ISTAT, FORZLVMENS1_1 only
        "adjustment",             # ISTAT, FORZLVMENS1_1 only (N)
        "nace_code",
        "gender",                 # ISTAT 1/2/9, Eurostat M/F/T
        "age_group",
        "education",              # ISTAT EDU_LEV_HIGHEST, Eurostat isced11
        "citizenship",
        "unemployment_duration",
        "labprof_status_a",       # ISTAT NEET flows
        "euro_labour_status",     # ISTAT NEET flows
        "role_in_household",      # ISTAT NEET flows
    ],
    # The ISTAT ingestion already writes these names (frequency, gender, ...).
    istat_renames={},
    eurostat_renames={
        "sex": "gender",
        "age": "age_group",
        "isced11": "education",
        "citizen": "citizenship",
        "unit": "measure",
        "nace_r2": "nace_code",
    },
)


def merge_labour(config: dict) -> pd.DataFrame:
    """Every labour dataset's latest raw file, processed and stacked (common.py)."""
    return merge_domain(config, SPEC)


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import tempfile

    from ingestion.loaders.gcs_uploader import upload_processed

    config = load_config()
    df = merge_labour(config)

    if df.empty:
        print("No data to write.")
        sys.exit(1)

    with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False, prefix=f"{DOMAIN}_") as tmp:
        tmp_path = Path(tmp.name)

    df.to_parquet(tmp_path, index=False, engine="pyarrow")
    dest = upload_processed(tmp_path, DOMAIN, config, logger,
                            dest_filename=f"{DOMAIN}_{datetime.now().strftime('%Y-%m')}.parquet")
    tmp_path.unlink()

    print(f"\nProcessed file → {dest}")
    print(f"Shape: {df.shape}")
    print("\nRows by dataset, data type and measure:")
    print(df.groupby(["source_id", "dataset_code", "data_type", "measure"], dropna=False)
            .size().rename("n_rows").to_string())
