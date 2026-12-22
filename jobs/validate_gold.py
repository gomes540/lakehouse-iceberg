import os

from trino.dbapi import connect


def scalar(cur, sql: str):
    cur.execute(sql)
    row = cur.fetchone()
    return row[0] if row else None


def main():
    conn = connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user="airflow",
        catalog="iceberg",
    )
    cur = conn.cursor()
    checks = {
        "bronze.orders": "SELECT count(*) FROM iceberg.bronze.orders",
        "silver.orders": "SELECT count(*) FROM iceberg.silver.silver_orders",
        "gold.orders_daily": "SELECT count(*) FROM iceberg.gold.gold_orders_daily",
        "gold.sales_by_state": "SELECT count(*) FROM iceberg.gold.gold_sales_by_state",
    }
    for name, sql in checks.items():
        value = scalar(cur, sql)
        print(f"{name}={value}")
        if not value:
            raise SystemExit(f"Validation failed: {name} is empty")
    print("Gold validation succeeded")


if __name__ == "__main__":
    main()
