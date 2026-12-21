"""
processing/integrate/merge_social_economy.py

Stacks the social-economy datasets from ISTAT and Eurostat into one processed
parquet file, losslessly: every dimension is kept, nothing is de-duplicated,
and processing fails if two rows of a dataset share every dimension. The
rules are in processing/integrate/common.py; this module declares what the
social-economy domain contains.

ISTAT datasets (volunteering and associationism surveys). Every one of them
holds several data types (and the associationism flows two measures), which
dbt maps to indicators and units:

    Volunteering (Indagine sul Volontariato), fetched from 2013:
        85_84_DF_DCSA_VOLON1_1   by gender, age and form
        85_84_DF_DCSA_VOLON1_2   activity type by gender and form
        85_84_DF_DCSA_VOLON1_3   years active by gender and form
        85_84_DF_DCSA_VOLON1_4   by educational level and labour status
        85_84_DF_DCSA_VOLON1_5   by household size and economic resources
        85_84_DF_DCSA_VOLON1_6   by region and municipality type
        Data types: PGE15_UAAV (volunteers, thousands), PGE15_UAPV
        (volunteers, percentage), HUA_15 (total hours), HAUA_15 (average hours).

    Organised volunteering (same survey, organisational lens):
        85_171_DF_DCSA_VOLON_ORG1_1   by sector and multi-membership
        85_171_DF_DCSA_VOLON_ORG1_2   by institutional type (ODV, APS, ...)
        85_171_DF_DCSA_VOLON_ORG1_3   by motivation
        85_171_DF_DCSA_VOLON_ORG1_4   by personal impact
        Data types: PGE15_UAGAV (thousands), PGE15_UAGPV (percentage).

    Associationism (Aspetti della Vita Quotidiana), fetched from 2010:
        83_63_DF_DCCV_AVQ_PERSONE_129   by age
        83_63_DF_DCCV_AVQ_PERSONE_130   by age and educational level
        83_63_DF_DCCV_AVQ_PERSONE_131   by occupational status (aged 15+)
        83_63_DF_DCCV_AVQ_PERSONE_132   by region and municipality type
        Data types: six activities (VOL_ASS, NVOL_ASS, CULTU_ASS, ECO_ASS,
        FREE_UNION, MONE_ASS, prefixed 14_ or 15_ by age base); measures
        HSC (per 100 people) and THV (thousands).

    In VOLON1_6 and AVQ_PERSONE_132, REF_AREA mixes territories with
    municipality-type codes (all digits: 2, 3, 6 to 9 in December 2026).
    Those rows get Italy as the territory and the code in municipality_type;
    the raw code stays in territory_source_code. Before December 2026 they
    were padded to two digits and matched to six regions (02 Valle d'Aosta,
    03 Lombardia, ...).

Eurostat datasets (regional employment context):
    nama_10r_3empers    regional employment, NACE O-U (NUTS 0 to 2)
    sbs_r_nuts2021      local units by NACE and region (NUTS 0 to 2)

lfsa_egan22d belongs to the labour domain only.

Output written to:
    GCS: aiccon-data/processed/social_economy/social_economy_<YYYY-MM>.parquet
"""

from __future__ import annotations

import sys
import tempfile
from datetime import datetime
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from ingestion.loaders.base_loader import get_logger, load_config
from processing.integrate.common import DomainSpec, merge_domain

logger = get_logger("merge.social_economy")

DOMAIN = "social_economy"

# Dataset code -> description. The keys are also the datasets the digest
# expects (genai/facts.py) and the lists in dbt/models/intermediate/
# _intermediate.yml; update them together.
ISTAT_DATASET_META: dict[str, str] = {
    "85_84_DF_DCSA_VOLON1_1":        "Volunteering by gender, age and form",
    "85_84_DF_DCSA_VOLON1_2":        "Volunteering by activity type",
    "85_84_DF_DCSA_VOLON1_3":        "Volunteering by years active",
    "85_84_DF_DCSA_VOLON1_4":        "Volunteering by education and labour status",
    "85_84_DF_DCSA_VOLON1_5":        "Volunteering by household size and resources",
    "85_84_DF_DCSA_VOLON1_6":        "Volunteering by region and municipality type",
    "85_171_DF_DCSA_VOLON_ORG1_1":   "Organised volunteering by sector",
    "85_171_DF_DCSA_VOLON_ORG1_2":   "Organised volunteering by institutional type",
    "85_171_DF_DCSA_VOLON_ORG1_3":   "Organised volunteering by motivation",
    "85_171_DF_DCSA_VOLON_ORG1_4":   "Organised volunteering by personal impact",
    "83_63_DF_DCCV_AVQ_PERSONE_129": "Associationism by age",
    "83_63_DF_DCCV_AVQ_PERSONE_130": "Associationism by age and education",
    "83_63_DF_DCCV_AVQ_PERSONE_131": "Associationism by occupational status",
    "83_63_DF_DCCV_AVQ_PERSONE_132": "Associationism by region and municipality type",
}

EUROSTAT_DATASET_META: dict[str, str] = {
    "nama_10r_3empers": "Employment, NACE O-U, NUTS 0 to 2",
    "sbs_r_nuts2021":   "Local units by NACE, NUTS 0 to 2",
}

SPEC = DomainSpec(
    domain=DOMAIN,
    istat_datasets=ISTAT_DATASET_META,
    eurostat_datasets=EUROSTAT_DATASET_META,
    dimensions=[
        "data_type",          # ISTAT DATA_TYPE; Eurostat indic_sbs
        "measure",            # ISTAT MEASURE (AVQ); Eurostat unit
        "wstatus",            # Eurostat nama_10r_3empers (EMP)
        "nace_code",
        "gender",             # ISTAT 1/2/9
        "age_group",
        "education",          # ISTAT EDU_LEV_HIGHEST
        "labour_status",      # ISTAT LABOUR_PROFESS_STATUS_C (volunteering)
        "labour_status_b",    # ISTAT LABOUR_PROFESS_STATUS_B (associationism), another codelist
        "volunteering_form",
        "activity_type",
        "years_active",
        "household_size",
        "econ_resources",
        "municipality_type",  # decoded from REF_AREA, see the module docstring
        "multi_membership",
        "org_sector",
        "org_type",
        "motivation",
        "personal_impact",
    ],
    # The ISTAT ingestion already renames most dimensions (sex -> gender, ...);
    # LABOUR_PROFESS_STATUS_B has no rename there.
    istat_renames={"labour_profess_status_b": "labour_status_b"},
    eurostat_renames={
        "sex": "gender",
        "age": "age_group",
        "isced11": "education",
        "unit": "measure",
        "nace_r2": "nace_code",
        "indic_sbs": "data_type",
    },
    municipality_flows=frozenset({
        "85_84_DF_DCSA_VOLON1_6",
        "83_63_DF_DCCV_AVQ_PERSONE_132",
    }),
)


def merge_social_economy(config: dict) -> pd.DataFrame:
    """Every social-economy dataset's latest raw file, processed and stacked (common.py)."""
    return merge_domain(config, SPEC)


# ── Entry point ───────────────────────────────────────────────────────────────

if __name__ == "__main__":
    from ingestion.loaders.gcs_uploader import upload_processed

    config = load_config()
    df = merge_social_economy(config)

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
