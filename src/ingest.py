# /// script
# requires-python = ">=3.13"
# dependencies = ["boto3"]
# ///
"""Snapshot the most downloaded Hugging Face models and upload it to S3 (bronze).

API responses are stored byte for byte, one file per page, next to a manifest.
"""

import argparse
import datetime as dt
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

API_URL = "https://huggingface.co/api/models"
FIELDS = [
    "author",
    "createdAt",
    "downloads",
    "downloadsAllTime",
    "gated",
    "lastModified",
    "library_name",
    "likes",
    "pipeline_tag",
    "tags",
]
PAGE_SIZE = 1000
MIN_BYTES, MAX_BYTES = 1_000_000, 5_000_000
PREFIX = "hf-models/bronze"
RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"


def get(url):
    """Return (body, headers), waiting and retrying when the API rate-limits."""
    request = urllib.request.Request(url, headers={"User-Agent": "student-data-pipeline"})
    for attempt in range(5):
        try:
            with urllib.request.urlopen(request, timeout=60) as response:
                return response.read(), response.headers
        except urllib.error.HTTPError as error:
            if error.code not in (429, 500, 502, 503) or attempt == 4:
                raise
            time.sleep(30 * (attempt + 1))


def next_page(headers):
    match = re.search(r'<([^>]+)>;\s*rel="next"', headers.get("Link", ""))
    return match.group(1) if match else None


def fetch(folder, pages):
    if (folder / "manifest.json").exists():
        sys.exit(f"{folder} already holds a snapshot. Use --upload-only, or delete it first.")
    folder.mkdir(parents=True, exist_ok=True)

    query = [("sort", "downloads"), ("direction", "-1"), ("limit", PAGE_SIZE)]
    query += [("expand[]", field) for field in FIELDS]
    url = f"{API_URL}?{urllib.parse.urlencode(query)}"
    first_url, files, ids = url, [], []

    for number in range(1, pages + 1):
        body, headers = get(url)
        models = json.loads(body)
        name = f"page_{number:04d}.json"
        (folder / name).write_bytes(body)
        ids += [model["id"] for model in models]
        files.append(
            {
                "name": name,
                "models": len(models),
                "bytes": len(body),
                "sha256": hashlib.sha256(body).hexdigest(),
            }
        )
        print(f"{name}: {len(models)} models, {len(body):,} bytes")
        url = next_page(headers)
        if not url:
            break

    manifest = {
        "source": first_url,
        "fetched_at_utc": dt.datetime.now(dt.UTC).isoformat(timespec="seconds"),
        "models": len(ids),
        "distinct_ids": len(set(ids)),
        "bytes": sum(f["bytes"] for f in files),
        "files": files,
    }
    (folder / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"total: {manifest['models']} models ({manifest['distinct_ids']} distinct), {manifest['bytes']:,} bytes")


def upload(folder, date):
    import boto3

    manifest = json.loads((folder / "manifest.json").read_text(encoding="utf-8"))
    if not MIN_BYTES <= manifest["bytes"] <= MAX_BYTES:
        sys.exit(f"Raw size {manifest['bytes']:,} bytes is outside 1-5 MB: adjust --pages.")

    endpoint = os.environ.get("S3_ENDPOINT_URL") or os.environ.get("AWS_ENDPOINT_URL")
    if not endpoint and os.environ.get("AWS_S3_ENDPOINT"):
        endpoint = f"https://{os.environ['AWS_S3_ENDPOINT']}"
    bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE")
    if not endpoint or not bucket:
        sys.exit("Missing S3 endpoint or bucket: run on Onyxia, or set S3_ENDPOINT_URL and LAB_BUCKET_NAME.")

    s3 = boto3.client("s3", endpoint_url=endpoint)
    for name in [f["name"] for f in manifest["files"]] + ["manifest.json"]:
        key = f"{PREFIX}/ingest_date={date}/{name}"
        s3.upload_file(str(folder / name), bucket, key)
        print(f"uploaded s3://{bucket}/{key}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pages", type=int, default=3, help="pages of 1000 models (default: 3)")
    parser.add_argument("--date", default=dt.datetime.now(dt.UTC).date().isoformat())
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--no-upload", action="store_true", help="fetch only")
    group.add_argument("--upload-only", action="store_true", help="upload an existing snapshot")
    args = parser.parse_args()

    folder = RAW_DIR / f"ingest_date={args.date}"
    if not args.upload_only:
        fetch(folder, args.pages)
    if not args.no_upload:
        upload(folder, args.date)


if __name__ == "__main__":
    main()
