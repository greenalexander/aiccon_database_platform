"""
processing/integrate/common.py

The processing shared by every domain merge (merge_labour.py,
merge_social_economy.py). A domain module declares its datasets and
dimensions in a DomainSpec and calls merge_domain().

Processing is lossless (step 6 of the dbt refactor, December 2026):

  - Every dimension the APIs return reaches the processed file under a
    stable name, and the raw territory code is kept beside the harmonised
    NUTS code. Codes are kept as the source writes them (ISTAT gender stays
    1/2/9); dbt harmonises them through its seeds.
  - Nothing is de-duplicated and no source is preferred over another. Which
    dataset, edition, indicator and unit to use is decided in dbt.
  - Instead, processing fails when two rows of one dataset share every
    dimension (DuplicateObservationError), and when a raw file has a column
    that is not declared here (UnknownColumnError), so that a new dimension
    from a source stops the run instead of being dropped silently. A failed
    domain uploads nothing; load_raw then keeps loading the previous file.

What processing still does: geography lookup (nuts_mapper), NACE labels,
period columns, value conversion (rows without a value are dropped), and
removal of the EU and euro-area aggregates. Indicators and units are no
longer set here: dbt maps dataset, data type and measure to them.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import pandas as pd
from google.cloud import storage

from ingestion.loaders.base_loader import get_logger, raw_gcs_prefix
from processing.harmonise.nuts_mapper import harmonise_geo, load_nuts_mapping

logger = get_logger("merge.common")


class UnknownColumnError(ValueError):
    """A raw file has a column that processing does not declare."""


class DuplicateObservationError(ValueError):
    """Two rows of one dataset share every dimension."""


# ── Columns ───────────────────────────────────────────────────────────────────

# Raw columns that are neither dimensions nor values, handled the same way in
# every domain.
METADATA_COLUMNS = ["source_id", "dataset_code", "extracted_at"]
FLAG_COLUMNS = ["obs_status", "obs_conf", "obs_pre_break"]      # kept when present
# ISTAT unit attributes, kept when present. In December 2026 only the
# volunteer counts carry them (PGE15_UAAV, PGE15_UAGAV: PURE_NUMB, multiplier
# 3, i.e. thousands); dbt's indicator seed is checked against them.
UNIT_COLUMNS = ["unit_meas", "unit_mult"]
EMPTY_ONLY_COLUMNS = ["base_per"]                              # dropped; must be empty
IGNORED_COLUMN_RE = re.compile(
    r"^(note_.+"          # ISTAT: references to footnotes, not data
    r"|.+_label"          # Eurostat: code labels, kept in our seeds instead
    r"|nuts_level"        # Eurostat ingestion: recomputed from the code here
    r"|dataflow)$"        # ISTAT: repeats dataset_code
)

# Output columns every domain has, in order. The domain's dimensions follow
# GEOGRAPHY_COLUMNS; the value, its unit attributes and flags, and
# extracted_at close the row.
HEAD_COLUMNS = ["source_id", "dataset_code", "period_label", "time", "frequency"]
GEOGRAPHY_COLUMNS = [
    "territory_source_code", "nuts_code", "nuts_level", "country_code",
    "nuts_name_it", "nuts_name_en", "macro_area", "geo_unmatched",
]
TAIL_COLUMNS = ["value", *UNIT_COLUMNS, *FLAG_COLUMNS, "extracted_at"]

# Raw name -> output name for the columns common to every provider. Domain
# specs add their own.
COMMON_RENAMES = {
    "geo": "territory_source_code",
    "time": "period_label",
    "freq": "frequency",
}

# Eurostat aggregates that are not territories. EA21 is not listed, as it was
# not before December 2026: dbt labels it out of scope.
AGGREGATE_CODES = {"EU27_2020", "EU27", "EA", "EA19", "EA20"}


@dataclass(frozen=True)
class DomainSpec:
    """What one domain's merge reads and writes.

    istat_datasets, eurostat_datasets: dataset code -> short description, in
        the order they are processed. The digest (genai/facts.py) reads their
        keys as the datasets the domain is expected to contain.
    dimensions: the domain's dimension columns in output order, after
        frequency, the period and the territory (which every domain has).
    istat_renames, eurostat_renames: raw column name -> output name, on top
        of COMMON_RENAMES. A raw column already named as an output dimension
        needs no entry.
    municipality_flows: ISTAT datasets whose REF_AREA mixes territories with
        municipality-type codes (all-digit codes). Those rows get Italy as
        their territory and the code in municipality_type.
    """
    domain: str
    istat_datasets: dict[str, str]
    eurostat_datasets: dict[str, str]
    dimensions: list[str]
    istat_renames: dict[str, str] = field(default_factory=dict)
    eurostat_renames: dict[str, str] = field(default_factory=dict)
    municipality_flows: frozenset[str] = frozenset()

    @property
    def output_columns(self) -> list[str]:
        return [*HEAD_COLUMNS, *GEOGRAPHY_COLUMNS, *self.dimensions,
                "nace_label_en", *TAIL_COLUMNS]

    @property
    def key_columns(self) -> list[str]:
        """Columns that identify an observation: the uniqueness check's key."""
        return ["dataset_code", "period_label", "frequency", "territory_source_code",
                *self.dimensions]


# ── Small pure helpers ────────────────────────────────────────────────────────

def as_text(s: pd.Series) -> pd.Series:
    """Codes as trimmed strings, whatever type the raw file stored them in.

    Raw files written before December 2026 were read with type inference:
    codes arrive as int64, or as float64 (7.0) in a column with gaps. Whole
    floats are written without the decimal part. Blank strings become NA.
    """
    if pd.api.types.is_float_dtype(s):
        present = s.dropna()
        if (present == present.round()).all():
            s = s.astype("Int64")
    out = s.astype("string").str.strip()
    return out.mask(out == "", pd.NA)


def year_of(period: pd.Series) -> pd.Series:
    """'2023', '2023-Q2', '2023-04' -> 2023 (Int64); anything else -> NA."""
    return pd.to_numeric(period.str.extract(r"^(\d{4})", expand=False),
                         errors="coerce").astype("Int64")


def check_columns(df: pd.DataFrame, dataset_code: str, known: set[str]) -> None:
    """Fail on undeclared raw columns, and on empty-only columns that are not empty."""
    unknown = sorted(c for c in df.columns
                     if c not in known and not IGNORED_COLUMN_RE.match(c))
    if unknown:
        raise UnknownColumnError(
            f"{dataset_code}: raw columns not declared in processing: {unknown}. "
            "Add each to the domain's dimensions (or renames) in "
            "processing/integrate/merge_<domain>.py, or to the ignored columns in "
            "processing/integrate/common.py, and to the dbt staging model."
        )
    filled = {c: df[c].dropna().astype(str).value_counts().head(10).to_dict()
              for c in EMPTY_ONLY_COLUMNS if c in df.columns and df[c].notna().any()}
    if filled:
        raise UnknownColumnError(
            f"{dataset_code}: columns expected to be empty now have values "
            f"(value: rows) {filled}. Such an attribute can change what the values "
            "mean: decide how to carry it, then move it out of EMPTY_ONLY_COLUMNS "
            "in processing/integrate/common.py."
        )


def check_unique(df: pd.DataFrame, key_columns: list[str]) -> None:
    """Fail if two rows share every key column (NA counts as a value)."""
    dup = df.duplicated(subset=key_columns, keep=False)
    if not dup.any():
        return
    by_dataset = df.loc[dup, "dataset_code"].value_counts()
    example = (df.loc[dup, [*key_columns, "value"]].astype("string")
                 .sort_values(key_columns).head(6).to_string(index=False))
    raise DuplicateObservationError(
        f"{int(dup.sum()):,} rows share every dimension with another row of the same "
        "dataset, by dataset: "
        + ", ".join(f"{k} ({v:,})" for k, v in by_dataset.items())
        + ". A dimension is probably missing from the domain's spec. Example rows:\n"
        + example
    )


# ── I/O helpers ───────────────────────────────────────────────────────────────

RAW_NAME_RE = re.compile(r"^(?P<code>.+)_(?P<month>\d{4}-\d{2})\.parquet$")


def find_latest_raw(config: dict, domain: str, dataset_code: str) -> str | None:
    """GCS URI of the latest raw file named exactly <dataset_code>_<YYYY-MM>.parquet.

    Exact match rather than a prefix: a code that begins another one
    (NEET1_1 and NEET1_11) must not pick up the other's files. If this month's
    fetch failed, the latest earlier month is used.
    """
    bucket = config["gcs"]["bucket"]
    prefix = raw_gcs_prefix(config, domain)[len(f"gs://{bucket}/"):]
    months = []
    for b in storage.Client().list_blobs(bucket, prefix=prefix.rstrip("/") + "/"):
        m = RAW_NAME_RE.match(b.name.rsplit("/", 1)[-1])
        if m and m["code"] == dataset_code:
            months.append((m["month"], b.name))
    if not months:
        logger.warning(f"No raw parquet found for '{dataset_code}' in gs://{bucket}/{prefix}")
        return None
    return f"gs://{bucket}/{max(months)[1]}"


def find_mappings_dir() -> Path:
    here = Path(__file__).resolve()
    for parent in [here, *here.parents]:
        candidate = parent / "processing" / "mappings"
        if candidate.exists():
            return candidate
    raise FileNotFoundError("Could not find processing/mappings/ directory.")


def load_nace_labels() -> dict[str, str]:
    """NACE code -> English label, from processing/mappings/nace_labels.csv."""
    df = pd.read_csv(find_mappings_dir() / "nace_labels.csv", dtype=str)
    df = df.apply(lambda col: col.str.strip())
    return df.set_index("nace_code")["label_en"].to_dict()


# ── Processing one raw file ───────────────────────────────────────────────────

def process_dataset(
    raw: pd.DataFrame,
    dataset_code: str,
    provider: str,
    spec: DomainSpec,
    nuts_mapping: pd.DataFrame,
    nace_labels: dict[str, str],
) -> pd.DataFrame:
    """One raw file -> rows in the domain's output schema, nothing dropped but
    rows without a value."""
    renames = {**COMMON_RENAMES,
               **(spec.istat_renames if provider == "istat" else spec.eurostat_renames)}
    known = {*renames, *spec.dimensions, "frequency", "value",
             *METADATA_COLUMNS, *UNIT_COLUMNS, *FLAG_COLUMNS, *EMPTY_ONLY_COLUMNS}
    check_columns(raw, dataset_code, known)

    df = raw.drop(columns=[c for c in raw.columns
                           if IGNORED_COLUMN_RE.match(c) or c in EMPTY_ONLY_COLUMNS])
    df = df.rename(columns={k: v for k, v in renames.items() if k in df.columns})

    value = pd.to_numeric(df["value"], errors="coerce")
    df = df.loc[value.notna()].copy()
    df["value"] = value[value.notna()].astype("float64")

    for col in df.columns:
        if col not in ("value", "extracted_at"):
            df[col] = as_text(df[col])

    df["source_id"] = provider
    df["dataset_code"] = dataset_code
    df["time"] = year_of(df["period_label"])

    # Geography. The raw code stays in territory_source_code.
    lookup = df["territory_source_code"]
    if provider == "istat":
        is_municipality = lookup.str.fullmatch(r"\d+").fillna(False).astype(bool)
        if dataset_code in spec.municipality_flows:
            df["municipality_type"] = lookup.where(is_municipality)
            lookup = lookup.mask(is_municipality, "IT")
        elif is_municipality.any():
            raise UnknownColumnError(
                f"{dataset_code}: all-digit territory codes {sorted(lookup[is_municipality].unique())} "
                "outside the declared municipality flows. Check ISTAT's REF_AREA codelist."
            )
        geo = harmonise_geo(pd.DataFrame({"geo": lookup.to_numpy()}), source="istat",
                            mapping=nuts_mapping, geo_col="geo")
    else:
        geo = harmonise_geo(pd.DataFrame({"geo": lookup.to_numpy()}), source="eurostat")
        geo["geo_unmatched"] = False
    for col in GEOGRAPHY_COLUMNS[1:]:
        df[col] = geo[col].to_numpy() if col in geo.columns else pd.NA

    if "nace_code" in df.columns:
        df["nace_code"] = df["nace_code"].str.upper()
        df["nace_label_en"] = df["nace_code"].map(nace_labels)

    for col in spec.output_columns:
        if col not in df.columns:
            df[col] = pd.NA
    return df[spec.output_columns]


def enforce_types(df: pd.DataFrame, spec: DomainSpec) -> pd.DataFrame:
    """Fixed parquet types whatever the data: every code column is a string, so
    an all-NA column is never written as an integer or null column."""
    out = df.copy()
    for col in spec.output_columns:
        if col == "value":
            out[col] = out[col].astype("float64")
        elif col in ("time", "nuts_level"):
            out[col] = pd.to_numeric(out[col], errors="coerce").astype("Int64")
        elif col == "geo_unmatched":
            out[col] = out[col].astype("boolean")
        else:
            out[col] = out[col].astype("string")
    return out


# ── The domain merge ──────────────────────────────────────────────────────────

def merge_domain(config: dict, spec: DomainSpec) -> pd.DataFrame:
    """Load every declared dataset's latest raw file, process, stack and check."""
    nuts_mapping = load_nuts_mapping()
    nace_labels = load_nace_labels()

    frames: list[pd.DataFrame] = []
    for provider, datasets in (("istat", spec.istat_datasets),
                               ("eurostat", spec.eurostat_datasets)):
        logger.info(f"── {spec.domain}: {provider} datasets ──")
        for dataset_code in datasets:
            uri = find_latest_raw(config, spec.domain, dataset_code)
            if uri is None:
                continue
            raw = pd.read_parquet(uri, engine="pyarrow")
            df = process_dataset(raw, dataset_code, provider, spec, nuts_mapping, nace_labels)
            logger.info(f"  {dataset_code}: {len(raw):,} raw rows -> {len(df):,} rows "
                        f"({uri.rsplit('/', 1)[-1]})")
            if not df.empty:
                frames.append(df)

    if not frames:
        logger.error("No data to merge: check that raw parquet files exist in GCS.")
        return pd.DataFrame(columns=spec.output_columns)

    combined = enforce_types(pd.concat(frames, ignore_index=True), spec)

    aggregates = combined["nuts_code"].isin(AGGREGATE_CODES).fillna(False)
    if aggregates.any():
        logger.info(f"Removed {int(aggregates.sum()):,} rows of EU and euro-area aggregates.")
        combined = combined.loc[~aggregates].reset_index(drop=True)

    check_unique(combined, spec.key_columns)
    logger.info(f"{spec.domain}: {len(combined):,} rows from {len(frames)} datasets; "
                "no two rows of a dataset share every dimension.")
    return combined
