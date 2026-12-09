"""
Cleaning rules for raw sales CSVs: the ONE place they live.

Both the Airflow DAG and the unit tests import this module, so the
rules can never drift apart. Each rule matches the Step 2 design:
fix what can be safely corrected, reject what can't be trusted.
"""

import pandas as pd

# The columns the generator writes (all read as text)
RAW_COLUMNS = [
    "order_id", "order_date", "customer_id", "customer_name", "city",
    "product_id", "product_name", "category", "quantity", "unit_price",
    "payment_method",
]

# Columns written to the sales table, in table order
CLEAN_COLUMNS = [
    "order_id", "order_date", "customer_id", "customer_name", "city",
    "product_id", "product_name", "category", "quantity", "unit_price",
    "total_amount", "payment_method", "source_file",
]

# Rule 6: the two date formats we accept
DATE_FORMATS = ["%Y-%m-%d %H:%M:%S", "%d/%m/%Y %H:%M"]

# Rule 10: every spelling we've seen -> the official name
PAYMENT_ALIASES = {
    "mtn momo": "MTN MoMo",
    "momo": "MTN MoMo",
    "airtel money": "Airtel Money",
    "airtel": "Airtel Money",
    "card": "Card",
    "cash on delivery": "Cash on Delivery",
    "cash": "Cash on Delivery",
    "cod": "Cash on Delivery",
}

UNKNOWN = "Unknown"


def read_raw_csv(source):
    """Read a raw CSV with every value as text and blanks kept as ""."""
    return pd.read_csv(source, dtype=str, keep_default_na=False)


def parse_price(values):
    """Rules 4-5: "RWF 25,000" / "25,000 Frw" -> 25000; junk -> NaN."""
    cleaned = (values.str.upper()
               .str.replace(r"RWF|FRW|RF|,|\s", "", regex=True))
    return pd.to_numeric(cleaned, errors="coerce")


def parse_dates(values):
    """Rules 6-7: try each accepted format; anything else -> NaT."""
    result = pd.Series(pd.NaT, index=values.index, dtype="datetime64[ns]")
    for date_format in DATE_FORMATS:
        parsed = pd.to_datetime(values, format=date_format, errors="coerce")
        result = result.fillna(parsed)
    return result


def tidy_city(values):
    """Rules 8-9: "  cape TOWN " -> "Cape Town"; blank -> "Unknown"."""
    tidy = values.str.strip().str.title()
    return tidy.mask(tidy == "", UNKNOWN)


def tidy_name(values):
    """Rule 9: blank -> "Unknown". Names keep their own capitals."""
    tidy = values.str.strip()
    return tidy.mask(tidy == "", UNKNOWN)


def tidy_payment(values):
    """Rule 10: "momo", "CARD " -> official names; unknown -> "Unknown"."""
    key = values.str.strip().str.lower()
    return key.map(PAYMENT_ALIASES).fillna(UNKNOWN)


def clean_sales(raw, source_file):
    """Clean one raw file. Returns (clean DataFrame, stats dict).

    stats always satisfies:
    rows_read = duplicates_dropped + rows_rejected + rows_loaded
    """
    rows_read = len(raw)
    df = raw[RAW_COLUMNS].apply(lambda column: column.str.strip())

    # Rule 1: exact duplicates, then any repeated order_id (keep first)
    df = df.drop_duplicates()
    df = df[~(df["order_id"].ne("") & df["order_id"].duplicated())]
    duplicates_dropped = rows_read - len(df)

    # Convert the columns we need to check
    quantity = pd.to_numeric(df["quantity"], errors="coerce")
    price = parse_price(df["unit_price"])
    order_date = parse_dates(df["order_date"])

    # Rules 2, 3, 5, 7: reasons to reject (first failing rule wins)
    checks = {
        "missing_order_id": df["order_id"].eq(""),
        "bad_quantity": ~(quantity.gt(0) & quantity.mod(1).eq(0)),
        "bad_price": ~price.gt(0),
        "bad_date": order_date.isna(),
    }
    rejected = pd.Series(False, index=df.index)
    reject_reasons = {}
    for reason, failed in checks.items():
        new_failures = failed & ~rejected
        reject_reasons[reason] = int(new_failures.sum())
        rejected |= failed

    keep = ~rejected
    clean = df[keep].copy()
    clean["order_date"] = order_date[keep]
    clean["quantity"] = quantity[keep].astype("int64")
    clean["unit_price"] = price[keep].round().astype("int64")
    clean["city"] = tidy_city(clean["city"])
    clean["customer_name"] = tidy_name(clean["customer_name"])
    clean["payment_method"] = tidy_payment(clean["payment_method"])

    # Transformation: new columns
    clean["total_amount"] = clean["quantity"] * clean["unit_price"]
    clean["source_file"] = source_file
    clean = clean[CLEAN_COLUMNS].reset_index(drop=True)

    stats = {
        "source_file": source_file,
        "rows_read": rows_read,
        "duplicates_dropped": duplicates_dropped,
        "rows_rejected": int(rejected.sum()),
        "rows_loaded": len(clean),
        "reject_reasons": reject_reasons,
    }
    return clean, stats
