#!/usr/bin/env python3
"""
Create a Google Sheet listing every Cloud Storage bucket in one or more GCP
projects. Each project gets one tab: a simple bucket list named after the
project, or, for projects given in --breakdown, a "<project> - Classes" tab.

Bucket tab columns:
  A: Bucket Name
  B: Size              -> human-readable total size
  C: Size (bytes)
  D: Monthly cost ($)  -> at the STANDARD price
  E: Owner             -> left blank to fill in
  F: Owner's recommended action -> dropdown with Delete / Keep
  G: Deletion date    -> formatted as a date
  H: Comments

Bucket sizes come from Cloud Monitoring's storage/total_bytes metric, which
Google updates about once a day, so very recent changes may not show yet.
Reading it needs the Monitoring Viewer role (roles/monitoring.viewer) on the
project. Buckets with no recent metric data get a blank size.

A "<project> - Classes" tab shows the actual storage classes of the files in each of its buckets. For each
bucket, the folder tree is walked top-down, alphabetically. A folder whose files
all share one storage class is listed as a single row and not split further; a
folder with mixed classes is split into its subfolders, and any files sitting
directly in it are grouped by class as "<folder> (files only)" rows.

Exception: a folder whose files are all STANDARD (see VERSIONED_BREAKDOWN_CLASSES)
is split further only if it contains, somewhere below it, a "version folder":
one named v<number> (v1, v2, v17, ...) or just a number (17, 35.0, ...). It is
then split down to those version folders, each of which becomes one row; side
branches with no version folder below them are collapsed into one row each. An
all-STANDARD folder with no version folder below it is collapsed into one row
like any other uniform folder.

Classes tab columns:
  A: Bucket   B: Path   C: Storage Class   D: Size   E: Size (bytes)   F: File Count
  G: Monthly cost ($)   -> at that row's storage-class price
  H: Owner              -> left blank to fill in
  I: Owner's recommended storage class -> dropdown STANDARD / NEARLINE / COLDLINE /
                           ARCHIVE; pre-set to ARCHIVE when the class is ARCHIVE
  J: Storage class transition date -> for non-STANDARD rows, the earliest date any file in
                           that row moved to its current class (the object's
                           timeStorageClassUpdated, which is its creation date
                           if it was stored in that class from the start)
  K: Comments

Notes on the breakdown:
  - It lists every object in the bucket, so it is slow on very large buckets,
    and each list request (up to 1,000 objects) is billed as a Class A operation.
  - Zero-byte "folder placeholder" objects (names ending in "/") are ignored.
  - Only current object versions are counted.

A "<project> - DICOM Stores" tab (project set by --dicom-project, default
idc-dicom-review) lists every DICOM store in every Cloud Healthcare dataset in
every location of that project, using the Healthcare API's getDICOMStoreMetrics:
  A: Location   B: Dataset   C: DICOM Store
  D: Blob Storage (bytes)   E: Structured Storage (bytes)
  F: Total (bytes)          G: Total Size (human-readable)
  H: Monthly cost ($)   I: Owner   J: Owner's recommended action (Delete / Keep)
  K: Deletion date   L: Comments
Reading it needs healthcare.datasets.list, healthcare.dicomStores.list and
healthcare.dicomStores.get on that project (e.g. the Healthcare DICOM Viewer
or Healthcare Dataset Viewer role plus DICOM store access).

Monthly cost ($) is at-rest storage only (no operations, retrieval, network
or early-deletion charges), at the us-central1 list prices set near the top of
this script. Free tiers are ignored except Healthcare's first free GiB of
structured storage. Healthcare structured storage is tiered per billing
account, so the tiers are applied to the DICOM tab's total and each store gets
its proportional share. DICOM blob storage is priced as Standard class.

Setup:
  pip install google-cloud-storage google-api-python-client google-auth

Authentication (pick one):
  1) Your own Google account via Application Default Credentials:
       gcloud auth application-default login \
         --scopes=https://www.googleapis.com/auth/cloud-platform,https://www.googleapis.com/auth/spreadsheets,https://www.googleapis.com/auth/drive
  2) A service account key:
       export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json
     (Sheets created by a service account are owned by it, so use --share
      to give yourself access.)

On every tab the header row is bold and wrapped, every column is auto-sized
(but kept wide enough that no header word is split across lines),
and the tab ends with a bold "Total" row holding =SUM() of its Monthly cost column.

--tab-prefix puts a string in front of every generated tab name.

--spreadsheet takes the URL (or ID) of an existing spreadsheet to update instead
of creating a new one. A generated tab whose name matches an existing tab
(ignoring case) replaces it in place: everything in that tab, including any
Owner / Delete / Archive entries typed into it, is cleared and rewritten. Other
generated tabs are added at the end, and tabs the script doesn't generate are
left alone. The account in settings.CREDENTIALS_PATH needs edit access to that
spreadsheet.

A new spreadsheet is shared with --share (default: bcliffor@systemsbiology.org).

Usage:
  python buckets_to_sheet.py --projects project-a project-b
  python buckets_to_sheet.py --projects project-a project-b --breakdown project-b
  python buckets_to_sheet.py --projects project-a project-b --share you@example.com
  python buckets_to_sheet.py --tab-prefix "2026-11 " \
      --spreadsheet https://docs.google.com/spreadsheets/d/SPREADSHEET_ID/edit
"""

import argparse
import os
import re
import sys
from datetime import date, datetime, timedelta, timezone

import google.auth
from google.cloud import storage
from googleapiclient.discovery import build

import settings  # provides CREDENTIALS_PATH

SCOPES = [
    "https://www.googleapis.com/auth/cloud-platform",
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]

BUCKET_HEADERS = [
    "Bucket Name", "Size", "Size (bytes)", "Monthly cost ($)",
    "Owner", "Owner's recommended action", "Deletion date", "Comments",
]
CLASS_HEADERS = [
    "Bucket", "Path", "Storage Class", "Size", "Size (bytes)", "File Count", "Monthly cost ($)",
    "Owner", "Owner's recommended storage class", "Storage class transition date", "Comments",
]
MAX_TAB_NAME = 100  # Google Sheets limit
STORAGE_CLASSES = ["STANDARD", "NEARLINE", "COLDLINE", "ARCHIVE"]
CLASS_TAB_SUFFIX = " - Classes"
DICOM_TAB_SUFFIX = " - DICOM Stores"
DICOM_HEADERS = [
    "Location", "Dataset", "DICOM Store",
    "Blob Storage (bytes)", "Structured Storage (bytes)", "Total (bytes)", "Total Size",
    "Monthly cost ($)", "Owner", "Owner's recommended action", "Deletion date", "Comments",
]

# ---------------------------------------------------------------------------
# Prices (USD, us-central1, list prices as of November 2026). Google's "GB" in
# these prices is a gibibyte (2**30 bytes). Update these if prices change.
# ---------------------------------------------------------------------------
GIB = 2 ** 30
# Cloud Storage at-rest price per GiB-month, by storage class.
GCS_PRICE_PER_GIB_MONTH = {
    "STANDARD": 0.020,
    "NEARLINE": 0.010,
    "COLDLINE": 0.004,
    "ARCHIVE": 0.0012,
    # Legacy class names, billed as Standard in a single region.
    "REGIONAL": 0.020,
    "MULTI_REGIONAL": 0.020,
}
# Cloud Healthcare API, DICOM stores. Blob storage priced as Standard class.
HEALTHCARE_BLOB_PER_GIB_MONTH = 0.020
# Structured storage tiers: (tier size in GiB or None for "the rest", price per GiB-month).
HEALTHCARE_STRUCTURED_TIERS = [(1, 0.0), (1023, 0.24), (None, 0.19)]
VERSIONED_BREAKDOWN_CLASSES = {"STANDARD"}  # uniform folders of these classes split down to version folders
VERSION_FOLDER = re.compile(r"v\d+|\d+(?:\.\d+)?")  # full-match: v17, 17, 35.0
WRITE_CHUNK_ROWS = 5000  # rows per Sheets write request

sys.setrecursionlimit(10000)  # folder trees can be deep


# ---------------------------------------------------------------------------
# Project / bucket lookups
# ---------------------------------------------------------------------------

def get_project_name(project_id, credentials):
    """Return the project's display name, falling back to its ID."""
    try:
        crm = build("cloudresourcemanager", "v3", credentials=credentials)
        project = crm.projects().get(name=f"projects/{project_id}").execute()
        return project.get("displayName") or project_id
    except Exception as exc:
        print(f"  Could not look up display name for '{project_id}' ({exc}); using the ID.")
        return project_id


def list_buckets(client):
    """Return a sorted list of bucket names."""
    return sorted(bucket.name for bucket in client.list_buckets())


def bucket_sizes(project_id, credentials):
    """Return {bucket name: total bytes} from Cloud Monitoring.

    The storage/total_bytes metric has one series per bucket per storage class,
    sampled about once a day; the latest point of each series is summed per bucket.
    """
    end = datetime.now(timezone.utc)
    start = end - timedelta(days=2)
    fmt = "%Y-%m-%dT%H:%M:%SZ"
    sizes = {}
    try:
        monitoring = build("monitoring", "v3", credentials=credentials)
        series_api = monitoring.projects().timeSeries()
        request = series_api.list(
            name=f"projects/{project_id}",
            filter='metric.type="storage.googleapis.com/storage/total_bytes"',
            interval_startTime=start.strftime(fmt),
            interval_endTime=end.strftime(fmt),
            view="FULL",
        )
        while request is not None:
            response = request.execute()
            for series in response.get("timeSeries", []):
                bucket = series["resource"]["labels"].get("bucket_name")
                points = series.get("points", [])
                if not bucket or not points:
                    continue
                value = points[0]["value"]  # points are newest first
                num = float(value.get("doubleValue", value.get("int64Value", 0)))
                sizes[bucket] = sizes.get(bucket, 0) + num
            request = series_api.list_next(request, response)
    except Exception as exc:
        print(f"  Could not read bucket sizes from Cloud Monitoring ({exc}); sizes left blank.")
    return {bucket: int(total) for bucket, total in sizes.items()}


# ---------------------------------------------------------------------------
# Storage-class breakdown
# ---------------------------------------------------------------------------

class Node:
    """One folder in a bucket's object tree."""

    __slots__ = ("children", "loose", "classes", "size", "count", "has_version_below", "class_date")

    def __init__(self):
        self.children = {}  # folder name -> Node
        # storage class -> [file count, total bytes, earliest class date] for files directly here
        self.loose = {}
        self.classes = set()  # every storage class anywhere in this subtree
        self.size = 0
        self.count = 0
        self.has_version_below = False  # a version folder exists somewhere beneath this one
        self.class_date = None  # earliest "YYYY-MM-DD" storage-class date in this subtree


def earliest(a, b):
    if a is None:
        return b
    if b is None:
        return a
    return min(a, b)


def build_tree(client, bucket_name):
    root = Node()
    seen = 0
    blobs = client.list_blobs(
        bucket_name,
        fields="items(name,size,storageClass,timeStorageClassUpdated,timeCreated),nextPageToken",
    )
    for blob in blobs:
        size = int(blob.size or 0)
        if blob.name.endswith("/") and size == 0:
            continue  # folder placeholder
        parts = blob.name.split("/")
        node = root
        for part in parts[:-1]:
            child = node.children.get(part)
            if child is None:
                child = node.children[part] = Node()
            node = child
        # When the object moved to its current storage class (equals its creation
        # time if it never changed class). RFC 3339 string; keep the date part.
        props = getattr(blob, "_properties", {}) or {}
        stamp = props.get("timeStorageClassUpdated") or props.get("timeCreated")
        class_date = stamp[:10] if stamp else None
        agg = node.loose.setdefault(blob.storage_class or "UNKNOWN", [0, 0, None])
        agg[0] += 1
        agg[1] += size
        agg[2] = earliest(agg[2], class_date)
        seen += 1
        if seen % 100_000 == 0:
            print(f"    ...{seen:,} objects read")
    summarize(root)
    return root


def summarize(node):
    """Fill in each node's subtree classes, size, count, date and version flag (post-order)."""
    for storage_class, (count, size, class_date) in node.loose.items():
        node.classes.add(storage_class)
        node.count += count
        node.size += size
        node.class_date = earliest(node.class_date, class_date)
    for name, child in node.children.items():
        summarize(child)
        node.classes |= child.classes
        node.count += child.count
        node.size += child.size
        node.class_date = earliest(node.class_date, child.class_date)
        if child.has_version_below or VERSION_FOLDER.fullmatch(name):
            node.has_version_below = True


def human_size(num_bytes):
    size = float(num_bytes)
    for unit in ["B", "KB", "MB", "GB", "TB", "PB"]:
        if size < 1024 or unit == "PB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024


def gcs_monthly_cost(num_bytes, storage_class):
    """At-rest Cloud Storage cost per month, or "" if the class has no known price."""
    rate = GCS_PRICE_PER_GIB_MONTH.get(storage_class)
    if rate is None or num_bytes == "":
        return ""
    return round(num_bytes / GIB * rate, 2)


def tiered_cost(gib, tiers):
    cost, remaining = 0.0, gib
    for tier_size, rate in tiers:
        portion = remaining if tier_size is None else min(remaining, tier_size)
        cost += portion * rate
        remaining -= portion
        if remaining <= 0:
            break
    return cost


SHEETS_EPOCH = date(1899, 12, 30)  # day 0 of Google Sheets date serial numbers


def class_row(bucket_name, path, storage_class, size, count, class_date):
    """One Classes-tab row.

    The recommended storage class is pre-set to ARCHIVE only for rows already in
    ARCHIVE. Non-STANDARD rows get the date their files moved to that class.
    """
    recommended = "ARCHIVE" if storage_class == "ARCHIVE" else ""
    archival_date = ""
    if storage_class and storage_class != "STANDARD" and class_date:
        archival_date = (date.fromisoformat(class_date) - SHEETS_EPOCH).days
    return [bucket_name, path, storage_class, human_size(size), size, count,
            gcs_monthly_cost(size, storage_class), "", recommended, archival_date, ""]


def uniform_rows(node, path, bucket_name, rows, name=""):
    """Top-down, alphabetical: emit the highest folders with a single storage class.

    A uniform folder whose class is in VERSIONED_BREAKDOWN_CLASSES is split
    further only while a version folder (v17, 17, 35.0, ...) lies beneath it;
    a version folder itself is never split.
    """
    if not node.classes:
        return
    uniform = len(node.classes) == 1
    keep_splitting = (
        uniform
        and node.classes & VERSIONED_BREAKDOWN_CLASSES
        and node.has_version_below
        and not VERSION_FOLDER.fullmatch(name)
    )
    if uniform and not keep_splitting:
        label = path or "(entire bucket)"
        storage_class = next(iter(node.classes))
        rows.append(class_row(bucket_name, label, storage_class, node.size, node.count, node.class_date))
        return
    if path:
        files_label = f"{path} (files only)" if node.children else path
    else:
        files_label = "(bucket root, files only)" if node.children else "(bucket root)"
    for storage_class in sorted(node.loose):
        count, size, class_date = node.loose[storage_class]
        rows.append(class_row(bucket_name, files_label, storage_class, size, count, class_date))
    for child_name in sorted(node.children):
        uniform_rows(node.children[child_name], f"{path}{child_name}/", bucket_name, rows, child_name)


def breakdown_rows(client, bucket_names):
    rows = []
    for bucket_name in bucket_names:
        print(f"  Scanning objects in '{bucket_name}'...")
        root = build_tree(client, bucket_name)
        if root.count == 0:
            rows.append(class_row(bucket_name, "(empty)", "", 0, 0, None))
        else:
            uniform_rows(root, "", bucket_name, rows)
    return rows


# ---------------------------------------------------------------------------
# Cloud Healthcare DICOM stores
# ---------------------------------------------------------------------------

def paged(collection, list_kwargs, items_key):
    """Yield every item from a paginated Discovery API list method."""
    request = collection.list(**list_kwargs)
    while request is not None:
        response = request.execute()
        yield from response.get(items_key, [])
        request = collection.list_next(request, response)


def dicom_store_rows(project_id, credentials):
    """One row per DICOM store in every Healthcare dataset in the project, in every location."""
    healthcare = build("healthcare", "v1", credentials=credentials)
    locations_api = healthcare.projects().locations()
    datasets_api = locations_api.datasets()
    stores_api = datasets_api.dicomStores()

    rows = []
    locations = [loc["locationId"] for loc in paged(locations_api, {"name": f"projects/{project_id}"}, "locations")]
    for location in sorted(locations):
        parent = f"projects/{project_id}/locations/{location}"
        try:
            datasets = [d["name"] for d in paged(datasets_api, {"parent": parent}, "datasets")]
        except Exception as exc:
            print(f"  Could not list datasets in {location} ({exc}); skipping.")
            continue
        for dataset_name in sorted(datasets):
            dataset_id = dataset_name.rsplit("/", 1)[-1]
            stores = [st["name"] for st in paged(stores_api, {"parent": dataset_name}, "dicomStores")]
            for store_name in sorted(stores):
                store_id = store_name.rsplit("/", 1)[-1]
                try:
                    metrics = stores_api.getDICOMStoreMetrics(name=store_name).execute()
                    blob = int(metrics.get("blobStorageSizeBytes", 0))
                    structured = int(metrics.get("structuredStorageSizeBytes", 0))
                    total = blob + structured
                    sizes = [blob, structured, total, human_size(total)]
                except Exception as exc:
                    print(f"  Could not read metrics for {store_name} ({exc}); sizes left blank.")
                    sizes = ["", "", "", ""]
                rows.append([location, dataset_id, store_id] + sizes + ["", "", "", ""])

    # Monthly cost (column H, index 7): blob at a flat rate; structured storage
    # tiered on the total across all stores, then shared out proportionally.
    total_structured = sum(r[4] for r in rows if r[4] != "")
    structured_cost = tiered_cost(total_structured / GIB, HEALTHCARE_STRUCTURED_TIERS)
    for r in rows:
        if r[3] == "":
            continue
        share = structured_cost * r[4] / total_structured if total_structured else 0.0
        r[7] = round(r[3] / GIB * HEALTHCARE_BLOB_PER_GIB_MONTH + share, 2)
    return rows


# ---------------------------------------------------------------------------
# Sheets helpers
# ---------------------------------------------------------------------------

def unique_tab_names(names):
    """Make tab names valid and unique (Sheets forbids duplicates)."""
    seen = set()
    result = []
    for name in names:
        base = name[:MAX_TAB_NAME]
        candidate, n = base, 2
        while candidate.lower() in seen:
            suffix = f" ({n})"
            candidate = base[: MAX_TAB_NAME - len(suffix)] + suffix
            n += 1
        seen.add(candidate.lower())
        result.append(candidate)
    return result


def a1_range(tab_name, cell="A1"):
    """Quote a tab name for use in A1 notation."""
    return "'" + tab_name.replace("'", "''") + "'!" + cell


def create_spreadsheet(title, tab_specs, credentials):
    """tab_specs: list of (tab name, row count, column count); grids are sized to fit."""
    sheets = build("sheets", "v4", credentials=credentials)
    spreadsheet = sheets.spreadsheets().create(
        body={
            "properties": {"title": title},
            "sheets": [
                {
                    "properties": {
                        "title": name,
                        "gridProperties": {"rowCount": max(rows, 2), "columnCount": cols},
                    }
                }
                for name, rows, cols in tab_specs
            ],
        },
        fields="spreadsheetId,spreadsheetUrl,sheets.properties(sheetId,title)",
    ).execute()
    return sheets, spreadsheet


def spreadsheet_id_from(value):
    """Accept a full Google Sheets URL or a bare spreadsheet ID."""
    match = re.search(r"/spreadsheets/d/([A-Za-z0-9_-]+)", value)
    return match.group(1) if match else value.strip()


def prepare_existing_spreadsheet(spreadsheet_id, tab_specs, credentials):
    """Get an existing spreadsheet ready for the generated tabs.

    A tab whose name matches a generated one (ignoring case, as Sheets does) is
    replaced in place: all its values, formatting and validation are cleared and
    its grid is resized, keeping its position. Other generated tabs are added at
    the end. Tabs the script doesn't generate are left untouched.
    """
    sheets = build("sheets", "v4", credentials=credentials)
    meta = sheets.spreadsheets().get(
        spreadsheetId=spreadsheet_id, fields="sheets.properties(sheetId,title)"
    ).execute()
    existing = {s["properties"]["title"].lower(): s["properties"]["sheetId"] for s in meta["sheets"]}

    requests = []
    for name, rows, cols in tab_specs:
        grid = {"rowCount": max(rows, 2), "columnCount": cols, "frozenRowCount": 0}
        sheet_id = existing.get(name.lower())
        if sheet_id is None:
            print(f"  Adding tab '{name}'.")
            requests.append({"addSheet": {"properties": {"title": name, "gridProperties": grid}}})
        else:
            print(f"  Replacing tab '{name}'.")
            requests.append({"updateCells": {"range": {"sheetId": sheet_id}, "fields": "*"}})
            requests.append({
                "updateSheetProperties": {
                    "properties": {"sheetId": sheet_id, "title": name, "gridProperties": grid},
                    "fields": "title,gridProperties.rowCount,gridProperties.columnCount,"
                              "gridProperties.frozenRowCount",
                }
            })
    sheets.spreadsheets().batchUpdate(
        spreadsheetId=spreadsheet_id, body={"requests": requests}
    ).execute()

    spreadsheet = sheets.spreadsheets().get(
        spreadsheetId=spreadsheet_id,
        fields="spreadsheetId,spreadsheetUrl,sheets.properties(sheetId,title)",
    ).execute()
    return sheets, spreadsheet


def write_rows(sheets, spreadsheet_id, tab_name, rows):
    """Write rows in chunks so large tabs stay under the API's request size limit."""
    for start in range(0, len(rows), WRITE_CHUNK_ROWS):
        sheets.spreadsheets().values().update(
            spreadsheetId=spreadsheet_id,
            range=a1_range(tab_name, f"A{start + 1}"),
            valueInputOption="RAW",
            body={"values": rows[start:start + WRITE_CHUNK_ROWS]},
        ).execute()


def header_requests(sheet_id, column_count):
    return [
        {
            "repeatCell": {
                "range": {"sheetId": sheet_id, "startRowIndex": 0, "endRowIndex": 1},
                "cell": {"userEnteredFormat": {"textFormat": {"bold": True}, "wrapStrategy": "WRAP"}},
                "fields": "userEnteredFormat.textFormat.bold,userEnteredFormat.wrapStrategy",
            }
        },
        {
            "updateSheetProperties": {
                "properties": {"sheetId": sheet_id, "gridProperties": {"frozenRowCount": 1}},
                "fields": "gridProperties.frozenRowCount",
            }
        },
    ]


def autosize_request(sheet_id, column_count):
    return {
        "autoResizeDimensions": {
            "dimensions": {
                "sheetId": sheet_id,
                "dimension": "COLUMNS",
                "startIndex": 0,
                "endIndex": column_count,
            }
        }
    }


def column_range(sheet_id, col, row_count):
    return {
        "sheetId": sheet_id,
        "startRowIndex": 1,
        "endRowIndex": max(row_count + 1, 2),  # header + data, at least one data row
        "startColumnIndex": col,
        "endColumnIndex": col + 1,
    }


def number_format_request(sheet_id, first_col, last_col, row_count):
    """Thousands separators on columns first_col..last_col (inclusive)."""
    return {
        "repeatCell": {
            "range": {**column_range(sheet_id, first_col, row_count), "endColumnIndex": last_col + 1},
            "cell": {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": "#,##0"}}},
            "fields": "userEnteredFormat.numberFormat",
        }
    }


def yes_no_request(sheet_id, col, row_count):
    return choice_request(sheet_id, col, row_count, ["Yes", "No"])


def choice_request(sheet_id, col, row_count, choices):
    """Dropdown limited to the given choices."""
    return {
        "setDataValidation": {
            "range": column_range(sheet_id, col, row_count),
            "rule": {
                "condition": {
                    "type": "ONE_OF_LIST",
                    "values": [{"userEnteredValue": c} for c in choices],
                },
                "showCustomUi": True,
                "strict": True,
            },
        }
    }


def date_column_requests(sheet_id, col, row_count):
    return [
        {
            "repeatCell": {
                "range": column_range(sheet_id, col, row_count),
                "cell": {"userEnteredFormat": {"numberFormat": {"type": "DATE", "pattern": "yyyy-mm-dd"}}},
                "fields": "userEnteredFormat.numberFormat",
            }
        },
        {
            "setDataValidation": {
                "range": column_range(sheet_id, col, row_count),
                "rule": {"condition": {"type": "DATE_IS_VALID"}, "strict": True},
            }
        },
    ]


def currency_request(sheet_id, col, row_count):
    return {
        "repeatCell": {
            "range": column_range(sheet_id, col, row_count),
            "cell": {"userEnteredFormat": {"numberFormat": {"type": "CURRENCY", "pattern": "$#,##0.00"}}},
            "fields": "userEnteredFormat.numberFormat",
        }
    }


def bucket_tab_requests(sheet_id, row_count):
    # A Bucket Name, B Size, C Size (bytes), D Monthly cost ($), E Owner,
    # F Owner's recommended action, G Deletion date, H Comments
    return (
        header_requests(sheet_id, 8)
        + [number_format_request(sheet_id, 2, 2, row_count),
           currency_request(sheet_id, 3, row_count),
           choice_request(sheet_id, 5, row_count, ["Delete", "Keep"])]
        + date_column_requests(sheet_id, 6, row_count)
        + [autosize_request(sheet_id, 8)]
    )


def class_tab_requests(sheet_id, row_count):
    # A Bucket, B Path, C Storage Class, D Size, E Size (bytes), F File Count,
    # G Monthly cost ($), H Owner, I Owner's recommended storage class, J Storage class transition date,
    # K Comments
    return (
        header_requests(sheet_id, 11)
        + [number_format_request(sheet_id, 4, 5, row_count),
           currency_request(sheet_id, 6, row_count),
           choice_request(sheet_id, 8, row_count, STORAGE_CLASSES)]
        + date_column_requests(sheet_id, 9, row_count)
        + [autosize_request(sheet_id, 11)]
    )


def dicom_tab_requests(sheet_id, row_count):
    # A Location, B Dataset, C DICOM Store, D Blob Storage (bytes), E Structured Storage (bytes),
    # F Total (bytes), G Total Size, H Monthly cost ($), I Owner, J Owner's recommended action,
    # K Deletion date, L Comments
    return (
        header_requests(sheet_id, 12)
        + [number_format_request(sheet_id, 3, 5, row_count),
           currency_request(sheet_id, 7, row_count),
           choice_request(sheet_id, 9, row_count, ["Delete", "Keep"])]
        + date_column_requests(sheet_id, 10, row_count)
        + [autosize_request(sheet_id, 12)]
    )


COST_COLUMN = {"buckets": 3, "classes": 6, "dicom": 7}  # index of "Monthly cost ($)" per tab kind


def column_letter(index):
    letters = ""
    index += 1
    while index:
        index, rem = divmod(index - 1, 26)
        letters = chr(ord("A") + rem) + letters
    return letters


def write_total_row(sheets, spreadsheet_id, tab_name, row_number, cost_col, last_data_row):
    """Write a 'Total' row with a SUM formula over the cost column."""
    letter = column_letter(cost_col)
    values = ["Total"] + [""] * (cost_col - 1) + [f"=SUM({letter}2:{letter}{last_data_row})"]
    sheets.spreadsheets().values().update(
        spreadsheetId=spreadsheet_id,
        range=a1_range(tab_name, f"A{row_number}"),
        valueInputOption="USER_ENTERED",
        body={"values": [values]},
    ).execute()


def total_row_requests(sheet_id, row_index, cost_col):
    """Bold the total row and give its cost cell the currency format."""
    return [
        {
            "repeatCell": {
                "range": {"sheetId": sheet_id, "startRowIndex": row_index, "endRowIndex": row_index + 1},
                "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
                "fields": "userEnteredFormat.textFormat.bold",
            }
        },
        {
            "repeatCell": {
                "range": {
                    "sheetId": sheet_id,
                    "startRowIndex": row_index,
                    "endRowIndex": row_index + 1,
                    "startColumnIndex": cost_col,
                    "endColumnIndex": cost_col + 1,
                },
                "cell": {"userEnteredFormat": {"numberFormat": {"type": "CURRENCY", "pattern": "$#,##0.00"}}},
                "fields": "userEnteredFormat.numberFormat",
            }
        },
    ]


# Rough width of one character of the bold, 10 pt header font, plus cell padding.
HEADER_CHAR_PX = 9
HEADER_PADDING_PX = 14


def header_min_widths(headers):
    """Narrowest width (px) that fits the longest single word of each header."""
    return [
        max(len(word) for word in (header.split() or [""])) * HEADER_CHAR_PX + HEADER_PADDING_PX
        for header in headers
    ]


def widen_for_headers(sheets, spreadsheet_id, tabs_with_headers):
    """After auto-sizing, widen any column too narrow for its longest header word.

    Wrapped header text breaks inside a word when the column is narrower than
    that word, so each column is kept at least that wide.
    tabs_with_headers: list of (tab name, sheet id, header list).
    """
    response = sheets.spreadsheets().get(
        spreadsheetId=spreadsheet_id,
        ranges=[a1_range(name, "1:1") for name, _, _ in tabs_with_headers],
        fields="sheets(properties.sheetId,data.columnMetadata.pixelSize)",
    ).execute()
    current = {}
    for sheet in response.get("sheets", []):
        data = sheet.get("data") or [{}]
        current[sheet["properties"]["sheetId"]] = [
            meta.get("pixelSize", 100) for meta in data[0].get("columnMetadata", [])
        ]

    requests = []
    for _, sheet_id, headers in tabs_with_headers:
        widths = current.get(sheet_id, [])
        for col, needed in enumerate(header_min_widths(headers)):
            have = widths[col] if col < len(widths) else 0
            if have < needed:
                requests.append({
                    "updateDimensionProperties": {
                        "range": {"sheetId": sheet_id, "dimension": "COLUMNS",
                                  "startIndex": col, "endIndex": col + 1},
                        "properties": {"pixelSize": needed},
                        "fields": "pixelSize",
                    }
                })
    if requests:
        sheets.spreadsheets().batchUpdate(
            spreadsheetId=spreadsheet_id, body={"requests": requests}
        ).execute()


def share_sheet(spreadsheet_id, email, credentials):
    """Give email edit access; returns False if Drive refuses (e.g. it's already the owner)."""
    drive = build("drive", "v3", credentials=credentials)
    try:
        drive.permissions().create(
            fileId=spreadsheet_id,
            body={"type": "user", "role": "writer", "emailAddress": email},
            sendNotificationEmail=False,
        ).execute()
        return True
    except Exception as exc:
        print(f"Could not share with {email} ({exc}).")
        return False


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="List GCS buckets per project into a new Google Sheet.")
    parser.add_argument("--projects", nargs="+", default=['idc-submission','idc-converted-data'], help="One or more GCP project IDs")
    parser.add_argument(
        "--breakdown", nargs="+", default=['idc-source-data'], metavar="PROJECT",
        help="Project IDs (from --projects) that get a per-folder storage-class tab "
             "instead of the simple bucket list",
    )
    parser.add_argument(
        "--dicom-project", default="idc-dicom-review",
        help="Project whose Healthcare DICOM stores get their own tab "
             "(default: idc-dicom-review; pass '' to skip)",
    )
    parser.add_argument(
        "--tab-prefix", default=f"{date.today():%Y/%m/%d} - ",
        help="String put in front of every generated tab name (default: today's date as 'yyyy/mm/dd - ')",
    )
    parser.add_argument(
        "--spreadsheet",
        default="https://docs.google.com/spreadsheets/d/1ILHzoANGhiIQBVBQJ86HeUOsw8F2UTxXxx0Ze8mLtxw/edit?gid=1018469035#gid=1018469035",
        help="URL (or ID) of an existing spreadsheet to update. Generated tabs replace "
             "existing tabs of the same name; others are added. Empty: create a new spreadsheet",
    )
    parser.add_argument("--title", default="GCS Buckets", help="Title for a new spreadsheet (default: 'GCS Buckets')")
    parser.add_argument("--share", default='bcliffor@systemsbiology.org', help="Email address to give edit access to the sheet")
    args = parser.parse_args()

    # Breakdown projects are processed even if they aren't listed in --projects.
    projects = list(args.projects) + [p for p in args.breakdown if p not in args.projects]

    os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = settings.CREDENTIALS_PATH
    credentials, _ = google.auth.default(scopes=SCOPES)

    # Each entry: (desired tab name, "buckets" | "classes" | "dicom", rows including header)
    tabs = []
    for project_id in projects:
        print(f"Project '{project_id}':")
        display_name = get_project_name(project_id, credentials)
        client = storage.Client(project=project_id, credentials=credentials)
        buckets = list_buckets(client)
        print(f"  Found {len(buckets)} bucket(s).")

        if project_id not in args.breakdown:
            sizes = bucket_sizes(project_id, credentials)
            bucket_rows = [BUCKET_HEADERS]
            for name in buckets:
                size = sizes.get(name)
                if size is None:
                    bucket_rows.append([name, "", "", "", "", "", ""])
                else:
                    bucket_rows.append([name, human_size(size), size, gcs_monthly_cost(size, "STANDARD"), "", "", ""])
            tabs.append((display_name, "buckets", bucket_rows))
        else:
            rows = breakdown_rows(client, buckets)
            class_tab = display_name[: MAX_TAB_NAME - len(CLASS_TAB_SUFFIX)] + CLASS_TAB_SUFFIX
            tabs.append((class_tab, "classes", [CLASS_HEADERS] + rows))
            print(f"  Storage-class breakdown: {len(rows)} row(s).")

    if args.dicom_project:
        print(f"DICOM stores in '{args.dicom_project}':")
        display_name = get_project_name(args.dicom_project, credentials)
        rows = dicom_store_rows(args.dicom_project, credentials)
        print(f"  Found {len(rows)} DICOM store(s).")
        dicom_tab = display_name[: MAX_TAB_NAME - len(DICOM_TAB_SUFFIX)] + DICOM_TAB_SUFFIX
        tabs.append((dicom_tab, "dicom", [DICOM_HEADERS] + rows))

    tab_names = unique_tab_names([args.tab_prefix + name for name, _, _ in tabs])

    # +1 row on every tab for the Total row
    tab_specs = [(name, len(rows) + 1, len(rows[0])) for name, (_, _, rows) in zip(tab_names, tabs)]
    if args.spreadsheet:
        spreadsheet_id = spreadsheet_id_from(args.spreadsheet)
        print(f"Updating existing spreadsheet {spreadsheet_id}:")
        sheets, spreadsheet = prepare_existing_spreadsheet(spreadsheet_id, tab_specs, credentials)
    else:
        sheets, spreadsheet = create_spreadsheet(args.title, tab_specs, credentials)
    spreadsheet_id = spreadsheet["spreadsheetId"]
    sheet_ids = {s["properties"]["title"].lower(): s["properties"]["sheetId"] for s in spreadsheet["sheets"]}

    requests = []
    for tab_name, (_, kind, rows) in zip(tab_names, tabs):
        sheet_id = sheet_ids[tab_name.lower()]
        write_rows(sheets, spreadsheet_id, tab_name, rows)
        data_rows = len(rows) - 1
        cost_col = COST_COLUMN[kind]
        write_total_row(sheets, spreadsheet_id, tab_name, len(rows) + 1, cost_col, len(rows))
        requests.extend(total_row_requests(sheet_id, len(rows), cost_col))
        if kind == "buckets":
            requests.extend(bucket_tab_requests(sheet_id, data_rows))
        elif kind == "dicom":
            requests.extend(dicom_tab_requests(sheet_id, data_rows))
        else:
            requests.extend(class_tab_requests(sheet_id, data_rows))

    sheets.spreadsheets().batchUpdate(
        spreadsheetId=spreadsheet_id, body={"requests": requests}
    ).execute()

    widen_for_headers(sheets, spreadsheet_id, [
        (tab_name, sheet_ids[tab_name.lower()], rows[0])
        for tab_name, (_, _, rows) in zip(tab_names, tabs)
    ])

    # Only a newly created sheet needs sharing; an existing one already has its owner.
    if not args.spreadsheet and args.share and share_sheet(spreadsheet_id, args.share, credentials):
        print(f"Shared with {args.share}.")

    print(f"Done: {spreadsheet['spreadsheetUrl']}")


if __name__ == "__main__":
    main()
