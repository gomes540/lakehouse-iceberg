import io
import os

import pandas as pd
import pyarrow as pa
from pyiceberg.exceptions import NamespaceAlreadyExistsError, NoSuchTableError

from common import OLIST_FILES, iceberg_catalog, minio_client


def ensure_namespace(catalog, namespace: str) -> None:
    try:
        catalog.create_namespace(namespace)
        print(f"Created namespace {namespace}")
    except NamespaceAlreadyExistsError:
        print(f"Namespace {namespace} already exists")


def load_table(catalog, table_name: str, frame: pd.DataFrame) -> None:
    identifier = f"bronze.{table_name}"
    arrow_table = pa.Table.from_pandas(frame, preserve_index=False)
    try:
        table = catalog.load_table(identifier)
        table.overwrite(arrow_table)
        print(f"Overwrote {identifier} with {len(frame)} rows")
    except NoSuchTableError:
        table = catalog.create_table(identifier, schema=arrow_table.schema)
        table.append(arrow_table)
        print(f"Created {identifier} with {len(frame)} rows")


def main():
    catalog = iceberg_catalog()
    s3 = minio_client()
    for namespace in ("bronze", "silver", "gold"):
        ensure_namespace(catalog, namespace)

    for table_name, filename in OLIST_FILES.items():
        obj = s3.get_object(Bucket="landing", Key=f"olist/{filename}")
        frame = pd.read_csv(io.BytesIO(obj["Body"].read()))
        load_table(catalog, table_name, frame)


if __name__ == "__main__":
    os.chdir(os.path.dirname(__file__))
    main()
