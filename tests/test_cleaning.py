"""
Unit tests for the shared cleaning rules (dags/sales_utils/cleaning.py).

Run from the project root:  pytest
No Docker needed: these test the Python logic on its own.
"""

import pandas as pd
import pytest

from generate_sales import generate_rows
from sales_utils.cleaning import (
    CLEAN_COLUMNS, clean_sales, parse_dates, parse_price, tidy_city,
    tidy_name, tidy_payment,
)

# One valid order, as text, exactly like a CSV row from the generator
GOOD_ROW = {
    "order_id": "ORD-1-0001", "order_date": "2026-11-29 17:58:10",
    "customer_id": "CUST-0096", "customer_name": "Yohana Nazari",
    "city": "Kigali", "product_id": "P-015",
    "product_name": "Kinyarwanda Novel", "category": "Books",
    "quantity": "4", "unit_price": "10800", "payment_method": "MTN MoMo",
}


def make_raw(*changes):
    """Build a raw DataFrame: one row per dict of changes to GOOD_ROW."""
    rows = []
    for number, change in enumerate(changes, start=1):
        row = {**GOOD_ROW, "order_id": f"ORD-1-{number:04d}"}
        row.update(change)
        rows.append(row)
    return pd.DataFrame(rows, dtype=str)


# ---------- Rules 4-5: prices ----------
@pytest.mark.parametrize("text, expected", [
    ("10800", 10800),
    ("RWF 25,000", 25000),
    ("25,000 Frw", 25000),
    ("rf 1,200", 1200),
])
def test_parse_price_fixes_currency_and_commas(text, expected):
    assert parse_price(pd.Series([text])).iloc[0] == expected


@pytest.mark.parametrize("text", ["abc", "N/A", "free?", ""])
def test_parse_price_turns_junk_into_nan(text):
    assert pd.isna(parse_price(pd.Series([text])).iloc[0])


# ---------- Rules 6-7: dates ----------
def test_parse_dates_accepts_both_formats():
    parsed = parse_dates(pd.Series(["2026-11-23 14:05:12",
                                    "23/11/2026 14:05"]))
    assert parsed.tolist() == [pd.Timestamp("2026-11-23 14:05:12"),
                               pd.Timestamp("2026-11-23 14:05:00")]


@pytest.mark.parametrize("text", ["not a date", "N/A", "31/02/2026 10:00"])
def test_parse_dates_turns_junk_into_nat(text):
    assert pd.isna(parse_dates(pd.Series([text])).iloc[0])


# ---------- Rules 8-10: text tidying ----------
@pytest.mark.parametrize("text, expected", [
    ("  kigali ", "Kigali"), ("MUSANZE", "Musanze"),
    (" hUYE  ", "Huye"), ("", "Unknown"),
])
def test_tidy_city(text, expected):
    assert tidy_city(pd.Series([text])).iloc[0] == expected


def test_tidy_name_keeps_capitals_and_fills_blanks():
    names = tidy_name(pd.Series([" Honoré McDonald ", ""])).tolist()
    assert names == ["Honoré McDonald", "Unknown"]


@pytest.mark.parametrize("text, expected", [
    ("momo", "MTN MoMo"), ("MTN MOMO ", "MTN MoMo"),
    ("airtel", "Airtel Money"), ("CARD ", "Card"),
    ("COD", "Cash on Delivery"), ("bitcoin", "Unknown"),
])
def test_tidy_payment(text, expected):
    assert tidy_payment(pd.Series([text])).iloc[0] == expected


# ---------- clean_sales: the whole file ----------
def test_good_row_passes_untouched_and_gets_new_columns():
    clean, stats = clean_sales(make_raw({}), source_file="test.csv")
    assert list(clean.columns) == CLEAN_COLUMNS
    row = clean.iloc[0]
    assert row["total_amount"] == 4 * 10800
    assert row["source_file"] == "test.csv"
    assert stats["rows_loaded"] == 1


def test_each_bad_row_is_rejected_for_the_right_reason():
    raw = make_raw(
        {},                                 # good
        {"order_id": ""},                   # rule 2
        {"quantity": "-2"},                 # rule 3
        {"quantity": "2.5"},                # rule 3 (not whole)
        {"unit_price": "abc"},              # rule 5
        {"order_date": "not a date"},       # rule 7
    )
    clean, stats = clean_sales(raw, source_file="test.csv")
    assert stats["reject_reasons"] == {"missing_order_id": 1,
                                       "bad_quantity": 2, "bad_price": 1,
                                       "bad_date": 1}
    assert stats["rows_loaded"] == 1


def test_first_failing_rule_wins():
    raw = make_raw({"order_id": "", "quantity": "-1", "unit_price": "x"})
    _, stats = clean_sales(raw, source_file="test.csv")
    assert stats["rows_rejected"] == 1
    assert stats["reject_reasons"]["missing_order_id"] == 1
    assert stats["reject_reasons"]["bad_quantity"] == 0


def test_duplicates_are_dropped():
    raw = make_raw({})
    raw = pd.concat([raw, raw, raw], ignore_index=True)
    clean, stats = clean_sales(raw, source_file="test.csv")
    assert stats["duplicates_dropped"] == 2
    assert len(clean) == 1


def test_fixable_rows_are_fixed_not_rejected():
    raw = make_raw(
        {"unit_price": "RWF 10,800"},
        {"order_date": "29/11/2026 17:58"},
        {"city": "  kIGALI "},
        {"customer_name": ""},
        {"payment_method": "momo"},
    )
    clean, stats = clean_sales(raw, source_file="test.csv")
    assert stats["rows_rejected"] == 0
    assert clean["unit_price"].tolist() == [10800] * 5
    assert set(clean["city"]) == {"Kigali"}
    assert set(clean["payment_method"]) == {"MTN MoMo"}
    assert "Unknown" in clean["customer_name"].tolist()


# ---------- The generator's answer key ----------
@pytest.mark.parametrize("seed", [1, 7, 42, 123])
def test_cleaning_matches_the_generator_answer_key(seed):
    rows, dirty = generate_rows(row_count=500, dirty_rate=0.08, seed=seed)
    raw = pd.DataFrame(rows, dtype=str)
    clean, stats = clean_sales(raw, source_file="generated.csv")

    expected_rejected = (dirty["missing_order_id"] + dirty["bad_quantity"]
                         + dirty["price_not_a_number"]
                         + dirty["date_not_a_date"])
    assert stats["duplicates_dropped"] == dirty["duplicate_row"]
    assert stats["rows_rejected"] == expected_rejected
    assert stats["rows_loaded"] == 500 - expected_rejected
    assert stats["rows_read"] == (stats["duplicates_dropped"]
                                  + stats["rows_rejected"]
                                  + stats["rows_loaded"])
