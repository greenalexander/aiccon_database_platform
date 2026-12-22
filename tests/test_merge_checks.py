"""
Tests for processing/integrate/common.py: the lossless processing rules.
No network access: raw files are built in memory.
Run from the repository root:  uv run pytest tests/test_merge_checks.py -v
"""
import pandas as pd
import pytest

from processing.harmonise.nuts_mapper import load_nuts_mapping
from processing.integrate import common
from processing.integrate.merge_labour import SPEC as LABOUR
from processing.integrate.merge_social_economy import SPEC as SOCIAL_ECONOMY

NUTS = load_nuts_mapping()
NACE = {"Q87": "Residential care activities"}
META = {"source_id": "istat", "extracted_at": "2026-12-21T10:00:00+00:00"}


def istat_volunteering(**overrides) -> pd.DataFrame:
    """A minimal ISTAT volunteering raw file, as the text-reading ingestion writes it."""
    rows = {
        "freq": ["A", "A", "A", "A"],
        "geo": ["IT", "ITC1", "2", "2"],
        "data_type": ["PGE15_UAPV", "PGE15_UAPV", "PGE15_UAPV", "HAUA_15"],
        "volunteering_form": ["TOTAL"] * 4,
        "gender": ["9"] * 4,
        "age_group": ["Y_GE15"] * 4,
        "time": ["2023"] * 4,
        "value": [9.1, 8.0, 7.5, 18.2],
        "obs_status": [None, None, "e", None],
        "note_ds": [None] * 4,
        "unit_mult": [None] * 4,
        "dataset_code": ["85_84_DF_DCSA_VOLON1_6"] * 4,
        **META,
    }
    rows.update(overrides)
    return pd.DataFrame(rows)


def process(raw, code="85_84_DF_DCSA_VOLON1_6", provider="istat", spec=SOCIAL_ECONOMY):
    return common.process_dataset(raw, code, provider, spec, NUTS, NACE)


# ── as_text and periods ───────────────────────────────────────────────────────

def test_as_text_handles_old_raw_types():
    assert common.as_text(pd.Series([7, 99])).tolist() == ["7", "99"]
    assert common.as_text(pd.Series([7.0, None])).tolist()[0] == "7"
    assert common.as_text(pd.Series([7.0, None])).isna().tolist() == [False, True]
    assert common.as_text(pd.Series([" NA ", ""])).tolist()[0] == "NA"
    assert common.as_text(pd.Series([" NA ", ""])).isna().tolist() == [False, True]


def test_year_of_period_labels():
    s = pd.Series(["2023", "2023-Q2", "2023-04", "x"], dtype="string")
    assert common.year_of(s).tolist()[:3] == [2023, 2023, 2023]
    assert pd.isna(common.year_of(s).iloc[3])


# ── process_dataset ───────────────────────────────────────────────────────────

def test_municipality_codes_become_a_breakdown_of_italy():
    out = process(istat_volunteering())
    muni = out[out["territory_source_code"] == "2"]
    assert (muni["nuts_code"] == "IT").all()
    assert (muni["municipality_type"] == "2").all()
    region = out[out["territory_source_code"] == "ITC1"].iloc[0]
    assert region["nuts_code"] == "ITC1" and pd.isna(region["municipality_type"])


def test_digit_codes_outside_municipality_flows_fail():
    raw = istat_volunteering(dataset_code=["85_84_DF_DCSA_VOLON1_1"] * 4)
    with pytest.raises(common.UnknownColumnError, match="all-digit territory codes"):
        process(raw, code="85_84_DF_DCSA_VOLON1_1")


def test_flags_and_source_codes_are_kept():
    out = process(istat_volunteering())
    assert out["obs_status"].fillna("-").tolist() == ["-", "-", "e", "-"]
    assert out["gender"].unique().tolist() == ["9"]          # not recoded
    assert out["period_label"].unique().tolist() == ["2023"]
    assert out["time"].unique().tolist() == [2023]
    assert list(out.columns) == SOCIAL_ECONOMY.output_columns


def test_undeclared_column_fails():
    raw = istat_volunteering(new_dimension=["X"] * 4)
    with pytest.raises(common.UnknownColumnError, match="new_dimension"):
        process(raw)


def test_filled_empty_only_column_fails():
    raw = istat_volunteering(base_per=["2015", None, None, None])
    with pytest.raises(common.UnknownColumnError, match="base_per"):
        process(raw)


def test_unit_attributes_are_kept():
    raw = istat_volunteering(unit_meas=["PURE_NUMB", None, None, None],
                             unit_mult=["3", None, None, None])
    out = process(raw)
    assert out["unit_mult"].fillna("-").tolist() == ["3", "-", "-", "-"]
    assert out["unit_meas"].iloc[0] == "PURE_NUMB"


def test_rows_without_value_are_dropped():
    raw = istat_volunteering(value=[9.1, None, 7.5, 18.2])
    assert len(process(raw)) == 3


def test_eurostat_renames_and_labels():
    raw = pd.DataFrame({
        "freq": ["A", "A"], "nace_r2": ["Q87", "Q87"], "indic_sbs": ["LOC_NR"] * 2,
        "geo": ["IT", "EU27_2020"], "geo_label": ["Italy", "EU"], "time": ["2024", "2024"],
        "value": [13448, 1], "obs_status": ["e", None], "nuts_level": [0, None],
        "dataset_code": ["sbs_r_nuts2021"] * 2, "source_id": ["eurostat"] * 2,
        "extracted_at": ["2026-12-21T10:00:00+00:00"] * 2,
    })
    out = process(raw, code="sbs_r_nuts2021", provider="eurostat")
    it = out.iloc[0]
    assert (it["data_type"], it["nace_code"], it["nace_label_en"], it["obs_status"]) == \
        ("LOC_NR", "Q87", "Residential care activities", "e")
    assert it["country_code"] == "IT" and not bool(it["geo_unmatched"])


# ── check_unique ──────────────────────────────────────────────────────────────

def test_duplicates_over_every_dimension_fail():
    out = process(istat_volunteering())
    doubled = pd.concat([out, out.iloc[[0]]], ignore_index=True)
    with pytest.raises(common.DuplicateObservationError, match="85_84_DF_DCSA_VOLON1_6"):
        common.check_unique(doubled, SOCIAL_ECONOMY.key_columns)


def test_rows_differing_in_one_dimension_pass():
    out = process(istat_volunteering())          # the two "2" rows differ in data_type only
    common.check_unique(out, SOCIAL_ECONOMY.key_columns)


def test_same_cell_in_two_datasets_passes():
    out = process(istat_volunteering())
    other = out.assign(dataset_code="85_84_DF_DCSA_VOLON1_1")
    common.check_unique(pd.concat([out, other], ignore_index=True), SOCIAL_ECONOMY.key_columns)


# ── Specs ─────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("spec", [LABOUR, SOCIAL_ECONOMY])
def test_specs_have_no_repeated_columns(spec):
    assert len(spec.output_columns) == len(set(spec.output_columns))
    assert "indicator_code" not in spec.output_columns


def test_lfsa_egan22d_is_labour_only():
    assert "lfsa_egan22d" in LABOUR.eurostat_datasets
    assert "lfsa_egan22d" not in SOCIAL_ECONOMY.eurostat_datasets
