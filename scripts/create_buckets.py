import os
import time

import boto3
from botocore.exceptions import ClientError, EndpointConnectionError


def client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ROOT_USER"],
        aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
        region_name="local-01",
    )


def ensure_bucket(s3, name: str) -> None:
    try:
        s3.create_bucket(Bucket=name)
        print(f"Created bucket {name}")
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
            print(f"Bucket {name} already exists")
            return
        raise


def main() -> None:
    last_error = None
    for attempt in range(30):
        try:
            s3 = client()
            ensure_bucket(s3, "landing")
            ensure_bucket(s3, "warehouse")
            print("MinIO buckets ready")
            return
        except (EndpointConnectionError, ClientError, Exception) as exc:
            last_error = exc
            print(f"Waiting for MinIO ({attempt + 1}/30): {exc}")
            time.sleep(2)
    raise SystemExit(f"MinIO bucket init failed: {last_error}")


if __name__ == "__main__":
    main()
