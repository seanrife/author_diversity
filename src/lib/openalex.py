"""OpenAlex Works snapshot discovery and release validation."""

import json
from time import monotonic
from urllib.request import urlopen


WORKS_PREFIX = "s3://openalex/data/parquet/works/"
MANIFEST_URL = "https://openalex.s3.amazonaws.com/data/parquet/works/manifest.json"


def snapshot_files(expected_date):
    """Read and validate the publisher's list of public Works Parquet files."""
    started = monotonic()
    print(f"Fetching the OpenAlex {expected_date} Works manifest.", flush=True)
    with urlopen(MANIFEST_URL, timeout=60) as response:
        manifest = json.load(response)
    if (manifest["date"], manifest["entity"], manifest["format"]) != (
        expected_date, "works", "parquet"
    ):
        raise ValueError(f"Expected public OpenAlex Works Parquet release {expected_date}")
    files = [record["url"] for record in manifest["files"]]
    if not files or len(set(files)) != len(files):
        raise ValueError("Manifest has no Works files or contains duplicate paths")
    if not all(path.startswith(WORKS_PREFIX) and path.endswith(".parquet") for path in files):
        raise ValueError("Manifest contains an unexpected Works file path")
    print(f"Found {len(files):,} Works files in {monotonic() - started:.1f}s.", flush=True)
    return files
