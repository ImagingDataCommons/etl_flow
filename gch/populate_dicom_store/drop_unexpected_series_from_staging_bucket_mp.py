#
# Copyright 2015-2021, Institute for Systems Biology
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

# """
# Validate that a bucket holds the correct set of instance blobs
# """
# import settings
# import builtins
# import json
# # Noramlly the progresslogger file is trunacated. The following causes it to be appended.
# # builtins.APPEND_PROGRESSLOGGER = True
# from utilities.logging_config import successlogger, progresslogger, errlogger
# from google.cloud import storage, bigquery
# from multiprocessing import Process, Queue
# from subprocess import run
#
#
# # Get all the blobs that are expected to be in the public bucket
# # Limited to series having a rev_idc_version LTE max_version
#
# def worker(input, args):
#     RETRIES=3
#     client = storage.Client()
#     bucket = client.bucket(args.bucket)
#     for series_uuids, n in iter(input.get, 'STOP'):
#             for series_uuid in series_uuids:
#                 try:
#                     instance_iterator = client.list_blobs(bucket, versions=False, page_size=args.batch, \
#                                      prefix=series_uuid, fields="items(name),nextPageToken")
#                     for page in instance_iterator.pages:
#                         for blob in page:
#                             successlogger.info(blob.name)
#                     progresslogger.info(series_uuid)
#                 except Exception as exc:
#                     errlogger.error(f'p{args.id}: Error {exc}')
#
# def get_unexpected_series_in_bucket(args):
#     client = storage.Client()
#     bucket = client.bucket(args.bucket)
#
#     try:
#         # Assume we've already got the list of expected series
#         with open(f"{settings.LOG_DIR}/unexpect_series.json") as f:
#             unexpected_series = json.load(f)
#     except:
#         errlogger.error(f'unexpected_series.json not fount')
#         exit(1)
#
#     return set(unexpected_series)
#
# def check_all_instances_mp(args):
#     client = storage.Client()
#     unexpected_series = get_unexpected_series_in_bucket(args)
#
#     for series_id in unexpected_series:
#         series = f'gs://{args.bucket}/{series_id}'
#         result = run(['gcloud', 'storage', 'rm', '--recursive', series])
#     return


import argparse
import json
from pathlib import Path
from google.cloud import storage


def delete_prefix(
    bucket_name: str,
    prefix: str,
    batch_size: int = 1000,
    dry_run: bool = False,
) -> int:
    """Recursively deletes all blobs under a GCS prefix in batches."""
    if not prefix:
        raise ValueError("Prefix must be a non-empty string.")

    # Normalize to end with '/' so only objects inside that prefix match
    normalized_prefix = prefix.rstrip("/") + "/"

    client = storage.Client()
    bucket = client.bucket(bucket_name)

    deleted_count = 0
    batch = []

    for blob in bucket.list_blobs(prefix=normalized_prefix):
        if dry_run:
            deleted_count += 1
            continue

        batch.append(blob)
        if len(batch) >= batch_size:
            with client.batch():
                for item in batch:
                    item.delete()
            deleted_count += len(batch)
            batch.clear()

    if not dry_run and batch:
        with client.batch():
            for item in batch:
                item.delete()
        deleted_count += len(batch)

    return deleted_count


def load_prefixes(json_path: Path) -> list[str]:
    """Loads and validates a JSON list of prefix strings."""
    with json_path.open("r", encoding="utf-8") as f:
        data = json.load(f)

    if not isinstance(data, list) or not all(isinstance(item, str) and item.strip() for item in data):
        raise ValueError("JSON file must contain a non-empty list of non-empty prefix strings.")

    return data


def delete_prefixes_from_json(
    bucket_name: str,
    json_path: str | Path,
    batch_size: int = 1000,
    dry_run: bool = False,
) -> dict[str, int]:
    """Calls delete_prefix for every prefix in the JSON file and returns counts."""
    prefixes = load_prefixes(Path(json_path))
    results: dict[str, int] = {}

    for prefix in prefixes:
        count = delete_prefix(
            bucket_name=bucket_name,
            prefix=prefix,
            batch_size=batch_size,
            dry_run=dry_run,
        )
        results[prefix] = count
        action = "Would delete" if dry_run else "Deleted"
        print(f"{action} {count} blobs for prefix '{prefix}'")

    return results


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Recursively delete GCS blobs for a list of prefixes from a JSON file."
    )
    parser.add_argument("--bucket", default='dicom_store_import_idc-open-data', help="Target GCS bucket name (without gs://)")
    parser.add_argument("--json-file", \
        default="/mnt/disks/idc-etl/logs/v26/validate_dicom_store_import_idc_open_data_bucket/unexpected_series.json", \
        type=Path, help="Path to JSON file with prefix list")
    parser.add_argument("--batch-size", type=int, default=1000, help="Number of deletes per client.batch()")
    parser.add_argument("--dry-run", action="store_true", default=True, help="Count matching blobs without deleting")
    args = parser.parse_args()

    delete_prefixes_from_json(
        bucket_name=args.bucket,
        json_path=args.json_file,
        batch_size=args.batch_size,
        dry_run=args.dry_run,
    )


if __name__ == "__main__":
    main()