import os

import boto3
from pyiceberg.catalog import load_catalog


OLIST_FILES = {
    "orders": "olist_orders_dataset.csv",
    "order_items": "olist_order_items_dataset.csv",
    "customers": "olist_customers_dataset.csv",
    "products": "olist_products_dataset.csv",
}

OLIST_BASE_URL = "https://raw.githubusercontent.com/olist/work-at-olist-data/master/datasets"


def minio_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ.get("MINIO_ROOT_USER", "lakehouse"),
        aws_secret_access_key=os.environ.get("MINIO_ROOT_PASSWORD", "lakehouse123"),
        region_name="local-01",
    )


def iceberg_catalog():
    return load_catalog(
        "olist",
        **{
            "type": "rest",
            "uri": os.environ.get("LAKEKEEPER_URI", "http://lakekeeper:8181") + "/catalog",
            "warehouse": "olist",
            "s3.endpoint": os.environ.get("MINIO_ENDPOINT", "http://minio:9000"),
            "s3.access-key-id": os.environ.get("MINIO_ROOT_USER", "lakehouse"),
            "s3.secret-access-key": os.environ.get("MINIO_ROOT_PASSWORD", "lakehouse123"),
            "s3.path-style-access": "true",
            "s3.region": "local-01",
        },
    )
