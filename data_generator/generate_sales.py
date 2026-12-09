"""
Synthetic sales data generator for the Mini Data Platform.

Creates a CSV of online-store orders for a Rwandan shop. About 8% of the
rows are deliberately "dirty" (duplicates, blanks, bad values) so the
Airflow DAG has real cleaning work to do.

Usage (from the project root, with the .venv active):
    python data_generator/generate_sales.py
    python data_generator/generate_sales.py --rows 20 --seed 42
    python data_generator/generate_sales.py --upload
"""

import argparse
import csv
import os
import random
import sys
from collections import Counter
from datetime import date, datetime, time, timedelta
from pathlib import Path

import boto3
from boto3.exceptions import S3UploadFailedError
from botocore.exceptions import ClientError, EndpointConnectionError
from faker import Faker

# ----- Catalogue: (product_id, name, category, base price in RWF) -----
PRODUCTS = [
    ("P-001", "Smartphone", "Electronics", 280000),
    ("P-002", "Wireless Earbuds", "Electronics", 35000),
    ("P-003", "Power Bank", "Electronics", 25000),
    ("P-004", "4K Monitor", "Electronics", 450000),
    ("P-005", "Kitenge Dress", "Clothing", 40000),
    ("P-006", "Running Shoes", "Clothing", 55000),
    ("P-007", "Rain Jacket", "Clothing", 30000),
    ("P-008", "Rwandan Coffee 500g", "Groceries", 8000),
    ("P-009", "Rwandan Tea 250g", "Groceries", 4000),
    ("P-010", "Honey 1kg", "Groceries", 12000),
    ("P-011", "Cooking Pot Set", "Home & Kitchen", 45000),
    ("P-012", "Agaseke Basket", "Home & Kitchen", 15000),
    ("P-013", "Football", "Sports", 15000),
    ("P-014", "Yoga Mat", "Sports", 20000),
    ("P-015", "Kinyarwanda Novel", "Books", 10000),
    ("P-016", "Cookbook", "Books", 18000),
]

# Kigali gets about half of all orders
CITIES = ["Kigali", "Musanze", "Huye", "Rubavu",
          "Rwamagana", "Muhanga", "Nyagatare", "Rusizi"]
CITY_WEIGHTS = [50, 9, 8, 8, 7, 6, 6, 6]

# Mobile money is the most common way to pay
PAYMENT_METHODS = ["MTN MoMo", "Airtel Money", "Card", "Cash on Delivery"]
PAYMENT_WEIGHTS = [45, 20, 20, 15]

# Messy spellings the DAG must standardise (cleaning rule 10)
MESSY_PAYMENTS = {
    "MTN MoMo": ["momo", "MTN MOMO ", " mtn momo"],
    "Airtel Money": ["airtel", " AIRTEL MONEY"],
    "Card": ["card", "CARD "],
    "Cash on Delivery": ["cash", "COD"],
}

# The 10 kinds of dirty data from the Step 2 design
DIRTY_TYPES = [
    "duplicate_row",  # 1  exact copy of a row
    "missing_order_id",  # 2  order_id blank
    "bad_quantity",  # 3  0 or negative
    "price_with_currency",  # 4  "RWF 25,000" or "25,000 Frw"
    "price_not_a_number",  # 5  "abc"
    "date_other_format",  # 6  "23/11/2026 14:05"
    "date_not_a_date",  # 7  "not a date"
    "messy_city",  # 8  "  kIGALI "
    "blank_name_or_city",  # 9  "" in customer_name or city
    "messy_payment",  # 10 "momo", "CARD "
]

# Where uploads go inside the bucket; Airflow watches this "folder"
INCOMING_PREFIX = "incoming/"

COLUMNS = [
    "order_id", "order_date", "customer_id", "customer_name", "city",
    "product_id", "product_name", "category", "quantity", "unit_price",
    "payment_method",
]


def round_to_100(amount):
    """Round a price to the nearest 100 RWF, the way shops price things."""
    return int(round(amount / 100) * 100)


def make_customers(fake, count):
    """Create a pool of customers, so some people buy more than once."""
    customers = []
    for number in range(1, count + 1):
        customers.append({
            "customer_id": f"CUST-{number:04d}",
            "customer_name": f"{fake.first_name()} {fake.last_name()}",
            "city": random.choices(CITIES, CITY_WEIGHTS)[0],
        })
    return customers


def make_clean_row(fake, batch_id, row_number, customers, window_start,
                   window_end):
    """Build one valid order. Every value is text, like a real CSV."""
    customer = random.choice(customers)
    product_id, name, category, base_price = random.choice(PRODUCTS)
    # Promotions: price varies up to 10% either way
    price = round_to_100(base_price * random.uniform(0.9, 1.1))
    order_date = fake.date_time_between(start_date=window_start,
                                        end_date=window_end)
    return {
        "order_id": f"ORD-{batch_id}-{row_number:04d}",
        "order_date": order_date.strftime("%Y-%m-%d %H:%M:%S"),
        "customer_id": customer["customer_id"],
        "customer_name": customer["customer_name"],
        "city": customer["city"],
        "product_id": product_id,
        "product_name": name,
        "category": category,
        "quantity": str(random.randint(1, 5)),
        "unit_price": str(price),
        "payment_method": random.choices(PAYMENT_METHODS,
                                         PAYMENT_WEIGHTS)[0],
    }


def make_dirty(row, kind):
    """Return the row(s) to write after damaging `row` in one way."""
    dirty = dict(row)
    if kind == "duplicate_row":
        return [row, dict(row)]
    if kind == "missing_order_id":
        dirty["order_id"] = ""
    elif kind == "bad_quantity":
        dirty["quantity"] = random.choice(["0", "-1", "-2"])
    elif kind == "price_with_currency":
        price = int(row["unit_price"])
        dirty["unit_price"] = random.choice(
            [f"RWF {price:,}", f"{price:,} Frw"])
    elif kind == "price_not_a_number":
        dirty["unit_price"] = random.choice(["abc", "N/A", "free?"])
    elif kind == "date_other_format":
        moment = datetime.strptime(row["order_date"], "%Y-%m-%d %H:%M:%S")
        dirty["order_date"] = moment.strftime("%d/%m/%Y %H:%M")
    elif kind == "date_not_a_date":
        dirty["order_date"] = random.choice(["not a date", "N/A"])
    elif kind == "messy_city":
        city = row["city"]
        dirty["city"] = random.choice(
            [f"  {city.lower()} ", city.upper(), f" {city.swapcase()}  "])
    elif kind == "blank_name_or_city":
        dirty[random.choice(["customer_name", "city"])] = ""
    elif kind == "messy_payment":
        dirty["payment_method"] = random.choice(
            MESSY_PAYMENTS[row["payment_method"]])
    return [dirty]


def generate_rows(row_count, dirty_rate, seed=None):
    """Create the orders. Returns (rows, Counter of dirty types)."""
    if seed is not None:
        random.seed(seed)
        Faker.seed(seed)
    # Rwanda's other official languages: English, French and Swahili
    fake = Faker(["en_GB", "fr_FR", "sw"])

    customers = make_customers(fake, count=150)
    batch_id = datetime.now().strftime("%Y%m%d%H%M%S")
    # Orders from the last 90 full days (up to midnight today)
    window_end = datetime.combine(date.today(), time.min)
    window_start = window_end - timedelta(days=90)

    rows = []
    dirty_counts = Counter()
    for row_number in range(1, row_count + 1):
        row = make_clean_row(fake, batch_id, row_number, customers,
                             window_start, window_end)
        if random.random() < dirty_rate:
            kind = random.choice(DIRTY_TYPES)
            dirty_counts[kind] += 1
            rows.extend(make_dirty(row, kind))
        else:
            rows.append(row)
    return rows, dirty_counts


def write_csv(rows, out_dir):
    """Write the rows to data/sales_YYYYMMDD_HHMMSS.csv; return the path."""
    out_dir.mkdir(parents=True, exist_ok=True)
    file_name = f"sales_{datetime.now():%Y%m%d_%H%M%S}.csv"
    path = out_dir / file_name
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    return path


def load_env_file(path=Path(".env")):
    """Read KEY=VALUE lines from .env into os.environ.

    Values already set in the environment win (setdefault), so CI can
    pass its own secrets without a .env file.
    """
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def upload_to_minio(path, endpoint):
    """Upload the CSV to <bucket>/incoming/ and return the object key."""
    load_env_file()
    try:
        bucket = os.environ["MINIO_BUCKET"]
        user = os.environ["MINIO_ROOT_USER"]
        password = os.environ["MINIO_ROOT_PASSWORD"]
    except KeyError as missing:
        sys.exit(f"Upload failed: {missing} is not set (check .env)")

    s3 = boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=user,
        aws_secret_access_key=password,
        region_name="us-east-1",  # MinIO accepts any region; boto3 needs one
    )
    key = f"{INCOMING_PREFIX}{path.name}"
    try:
        s3.upload_file(str(path), bucket, key)
        s3.head_object(Bucket=bucket, Key=key)  # prove it really arrived
    except EndpointConnectionError:
        sys.exit(f"Upload failed: cannot reach MinIO at {endpoint}. "
                 "Is it running? (docker compose ps)")
    except (ClientError, S3UploadFailedError) as error:
        sys.exit(f"Upload failed: {error}\n"
                 "Check MINIO_BUCKET and the MinIO login in .env")
    print(f"Uploaded to s3://{bucket}/{key}")
    return key


def parse_args():
    parser = argparse.ArgumentParser(
        description="Generate a synthetic Rwandan sales CSV.")
    parser.add_argument("--rows", type=int, default=500,
                        help="number of orders to create (default 500)")
    parser.add_argument("--dirty-rate", type=float, default=0.08,
                        help="share of orders to damage (default 0.08)")
    parser.add_argument("--seed", type=int, default=None,
                        help="same seed = same data (for testing)")
    parser.add_argument("--out-dir", type=Path, default=Path("data"),
                        help="folder for the CSV (default: data)")
    parser.add_argument("--upload", action="store_true",
                        help="also upload the CSV to MinIO")
    parser.add_argument("--endpoint", default="http://localhost:9000",
                        help="MinIO S3 API address "
                             "(default: http://localhost:9000)")
    args = parser.parse_args()
    # Reject impossible settings early, with a clear message
    if args.rows < 1:
        parser.error("--rows must be at least 1")
    if not 0 <= args.dirty_rate <= 1:
        parser.error("--dirty-rate must be between 0 and 1")
    return args


def main():
    args = parse_args()
    rows, dirty_counts = generate_rows(args.rows, args.dirty_rate,
                                       args.seed)
    path = write_csv(rows, args.out_dir)

    print(f"Wrote {len(rows)} lines for {args.rows} orders to {path}")
    print(f"Dirty orders: {sum(dirty_counts.values())}")
    for kind in DIRTY_TYPES:
        if dirty_counts[kind]:
            print(f"  {kind:<22} {dirty_counts[kind]}")

    if args.upload:
        upload_to_minio(path, args.endpoint)


if __name__ == "__main__":
    main()
