"""Load the six Walmart CSV files into the PostgreSQL ``raw`` schema.

Configure the connection with ``DATABASE_URL`` or the standard ``PGHOST``,
``PGPORT``, ``PGDATABASE``, ``PGUSER``, and ``PGPASSWORD`` variables. Install
``psycopg2-binary`` before running this script.

Rows whose primary keys already exist are skipped, so rerunning the loader
does not duplicate rows or overwrite existing records.
"""

from __future__ import annotations

import csv
import os
from pathlib import Path
from typing import Sequence

import psycopg2
from psycopg2 import sql


PROJECT_ROOT = Path(__file__).resolve().parent
DATA_DIR = PROJECT_ROOT / "walmart_dataset" / "data"
SCHEMA = "raw"

# CSV filename, destination table, ordered columns, and primary key.
TABLES: Sequence[tuple[str, str, tuple[str, ...], str]] = (
    (
        "customers.csv",
        "customers",
        (
            "customer_id", "first_name", "last_name", "email", "phone",
            "city", "province", "country", "created_timestamp",
            "updated_timestamp", "is_active",
        ),
        "customer_id",
    ),
    (
        "stores.csv",
        "stores",
        (
            "store_id", "store_name", "city", "province", "country",
            "created_timestamp", "updated_timestamp", "is_active",
        ),
        "store_id",
    ),
    (
        "products.csv",
        "products",
        (
            "product_id", "product_name", "category", "brand", "price",
            "created_timestamp", "updated_timestamp", "is_active",
        ),
        "product_id",
    ),
    (
        "employees.csv",
        "employees",
        (
            "employee_id", "store_id", "first_name", "last_name", "email",
            "job_title", "salary", "created_timestamp", "updated_timestamp",
            "is_active",
        ),
        "employee_id",
    ),
    (
        "orders.csv",
        "orders",
        (
            "order_id", "customer_id", "store_id", "order_timestamp",
            "payment_method", "order_status", "total_amount",
            "created_timestamp", "updated_timestamp", "is_active",
        ),
        "order_id",
    ),
    (
        "order_items.csv",
        "order_items",
        (
            "order_item_id", "order_id", "product_id", "quantity",
            "unit_price", "line_amount", "created_timestamp",
            "updated_timestamp", "is_active",
        ),
        "order_item_id",
    ),
)


def _connect() -> psycopg2.extensions.connection:
    """Open the target database connection using environment configuration."""
    database_url = os.getenv("DATABASE_URL")
    if database_url:
        return psycopg2.connect(database_url)

    required = ("PGDATABASE", "PGUSER", "PGPASSWORD")
    missing = [name for name in required if not os.getenv(name)]
    if missing:
        raise RuntimeError(
            "Set DATABASE_URL or provide the PostgreSQL environment variables: "
            + ", ".join(missing)
        )

    return psycopg2.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=os.getenv("PGPORT", "5432"),
        dbname=os.environ["PGDATABASE"],
        user=os.environ["PGUSER"],
        password=os.environ["PGPASSWORD"],
    )


def load_table(
    cursor: psycopg2.extensions.cursor,
    filename: str,
    table: str,
    columns: Sequence[str],
    primary_key: str,
) -> int:
    """Stage one CSV and insert only rows whose primary key is not present."""
    csv_path = DATA_DIR / filename
    if not csv_path.is_file():
        raise FileNotFoundError(f"CSV file not found: {csv_path}")

    with csv_path.open("r", encoding="utf-8-sig", newline="") as source:
        reader = csv.DictReader(source)
        actual_columns = tuple(reader.fieldnames or ())
        if actual_columns != tuple(columns):
            raise ValueError(
                f"Unexpected columns in {csv_path.name}: {actual_columns}; "
                f"expected {tuple(columns)}"
            )
        source.seek(0)

        staging_name = f"_load_{table}"
        cursor.execute(
            sql.SQL("CREATE TEMP TABLE {} (LIKE {}.{} INCLUDING DEFAULTS) ON COMMIT DROP").format(
                sql.Identifier(staging_name),
                sql.Identifier(SCHEMA),
                sql.Identifier(table),
            )
        )
        copy_statement = sql.SQL("COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE)").format(
            sql.Identifier(staging_name),
            sql.SQL(", ").join(sql.Identifier(column) for column in columns),
        )
        cursor.copy_expert(copy_statement.as_string(cursor), source)

    insert_statement = sql.SQL(
        "INSERT INTO {}.{} ({}) SELECT {} FROM {} "
        "ON CONFLICT ({}) DO NOTHING"
    ).format(
        sql.Identifier(SCHEMA),
        sql.Identifier(table),
        sql.SQL(", ").join(sql.Identifier(column) for column in columns),
        sql.SQL(", ").join(sql.Identifier(column) for column in columns),
        sql.Identifier(staging_name),
        sql.Identifier(primary_key),
    )
    cursor.execute(insert_statement)
    return cursor.rowcount


def main() -> None:
    """Load all CSVs in one transaction, rolling back if any file fails."""
    inserted_total = 0
    with _connect() as connection:
        with connection.cursor() as cursor:
            for filename, table, columns, primary_key in TABLES:
                inserted = load_table(cursor, filename, table, columns, primary_key)
                inserted_total += inserted
                print(f"{table}: inserted {inserted} new rows")

    print(f"Finished. Inserted {inserted_total} new rows in total.")


if __name__ == "__main__":
    main()
