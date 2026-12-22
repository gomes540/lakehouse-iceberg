import io
import os

import requests

from common import OLIST_BASE_URL, OLIST_FILES, minio_client


def main():
    s3 = minio_client()
    bucket = "landing"
    for filename in OLIST_FILES.values():
        url = f"{OLIST_BASE_URL}/{filename}"
        print(f"Downloading {url}")
        response = requests.get(url, timeout=120)
        response.raise_for_status()
        key = f"olist/{filename}"
        s3.put_object(Bucket=bucket, Key=key, Body=response.content)
        print(f"Wrote s3://{bucket}/{key} ({len(response.content)} bytes)")


if __name__ == "__main__":
    os.chdir(os.path.dirname(__file__))
    main()
