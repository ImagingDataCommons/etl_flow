from concurrent.futures import ThreadPoolExecutor, as_completed
import re
from google.cloud import bigquery
from google.cloud.exceptions import NotFound


def _rewrite_view_sql(
    sql: str,
    src_project: str,
    src_dataset: str,
    dst_project: str,
    dst_dataset: str,
) -> str:
    """Rewrite references to src_project.src_dataset into dst_project.dst_dataset.

    Handles backticked (`PA.DA.tbl`, `PA.DA.tbl`), partial backticked
    (`PA.DA`.tbl), and unquoted (PA.DA.tbl) table/view references, including
    trailing/truncated tokens like `PA.DA.<some_table` if ever present.
    """
    p = re.escape(src_project)
    d = re.escape(src_dataset)

    patterns = [
        # Fully backticked: `PA.DA.tbl` or `PA.DA.tbl`
        re.compile(
            rf"`{p}\.{d}\.([A-Za-z0-9_<>-]+)`",
            re.IGNORECASE,
        ),
        # Dataset backticked, table unquoted: `PA.DA`.tbl
        re.compile(
            rf"`{p}\.{d}`\.([A-Za-z0-9_<>-]+)",
            re.IGNORECASE,
        ),
        # Unquoted: PA.DA.tbl (avoid matching inside an email/identifier)
        re.compile(
            rf"(?<![A-Za-z0-9_`.-]){p}\.{d}\.([A-Za-z0-9_<>-]+)",
            re.IGNORECASE,
        ),
    ]

    def _replace_backticked(match: re.Match) -> str:
        obj_name = match.group(1)
        return f"`{dst_project}.{dst_dataset}.{obj_name}`"

    def _replace_unquoted(match: re.Match) -> str:
        obj_name = match.group(1)
        return f"{dst_project}.{dst_dataset}.{obj_name}"

    rewritten = sql
    rewritten = patterns[0].sub(_replace_backticked, rewritten)
    rewritten = patterns[1].sub(_replace_backticked, rewritten)
    rewritten = patterns[2].sub(_replace_unquoted, rewritten)
    return rewritten


def _copy_table_metadata(
    src_obj: bigquery.Table,
    dst_obj: bigquery.Table,
    *,
    include_schema_descriptions: bool = True,
) -> None:
    """Copy table/view-level metadata, especially description, labels, and column descriptions."""
    dst_obj.description = src_obj.description
    dst_obj.labels = dict(src_obj.labels) if src_obj.labels else {}
    dst_obj.friendly_name = src_obj.friendly_name

    if include_schema_descriptions and src_obj.schema:
        dst_obj.schema = src_obj.schema


def _copy_single_table(
    src_project: str,
    src_dataset: str,
    dst_project: str,
    dst_dataset: str,
    table_id: str,
) -> str:
    """Worker: copy one table and sync metadata using a per-task client."""
    client = bigquery.Client(project=dst_project)
    src_table_id = f"{src_project}.{src_dataset}.{table_id}"
    dst_table_id = f"{dst_project}.{dst_dataset}.{table_id}"

    src_table = client.get_table(src_table_id)

    job = client.copy_table(
        src_table_id,
        dst_table_id,
        job_config=bigquery.CopyJobConfig(write_disposition="WRITE_TRUNCATE"),
    )
    job.result()

    dst_table = client.get_table(dst_table_id)
    _copy_table_metadata(src_table, dst_table, include_schema_descriptions=True)
    client.update_table(
        dst_table,
        fields=["description", "labels", "friendly_name", "schema"],
    )
    return f"Copied TABLE + metadata {src_table_id} -> {dst_table_id}"


def _create_single_view(
    src_project: str,
    src_dataset: str,
    dst_project: str,
    dst_dataset: str,
    table_id: str,
) -> str:
    """Worker: recreate one view/materialized view with rewritten SQL and metadata."""
    client = bigquery.Client(project=dst_project)
    src_obj_id = f"{src_project}.{src_dataset}.{table_id}"
    dst_obj_id = f"{dst_project}.{dst_dataset}.{table_id}"

    src_obj = client.get_table(src_obj_id)
    dst_obj = bigquery.Table(dst_obj_id)

    if src_obj.table_type == "VIEW":
        dst_obj.view_query = _rewrite_view_sql(
            src_obj.view_query,
            src_project,
            src_dataset,
            dst_project,
            dst_dataset,
        )
        dst_obj.view_use_legacy_sql = src_obj.view_use_legacy_sql
    elif src_obj.table_type == "MATERIALIZED_VIEW":
        dst_obj.mview_query = _rewrite_view_sql(
            src_obj.mview_query,
            src_project,
            src_dataset,
            dst_project,
            dst_dataset,
        )
        dst_obj.mview_enable_refresh = src_obj.mview_enable_refresh
        dst_obj.mview_refresh_interval = src_obj.mview_refresh_interval

    _copy_table_metadata(src_obj, dst_obj, include_schema_descriptions=False)
    client.create_table(dst_obj)
    return f"Recreated {src_obj.table_type} + metadata {dst_obj_id}"


def recreate_and_clone_dataset(
    src_project: str,
    src_dataset: str,
    dst_project: str,
    dst_dataset: str,
    max_workers: int = 8,
) -> None:
    client = bigquery.Client(project=dst_project)

    src_dataset_ref = f"{src_project}.{src_dataset}"
    dst_dataset_ref = f"{dst_project}.{dst_dataset}"

    # 1. Capture source dataset metadata & location before deleting destination
    src_ds = client.get_dataset(src_dataset_ref)

    # 2. Delete destination dataset if it exists
    try:
        client.delete_dataset(
            dst_dataset_ref,
            delete_contents=True,
            not_found_ok=False,
        )
        print(f"Deleted dataset {dst_dataset_ref}")
    except NotFound:
        print(f"Dataset {dst_dataset_ref} does not exist; skipping delete")

    # 3. Recreate destination dataset with matching location & metadata
    dst_ds = bigquery.Dataset(dst_dataset_ref)
    dst_ds.location = src_ds.location
    dst_ds.description = src_ds.description
    dst_ds.labels = dict(src_ds.labels) if src_ds.labels else {}
    dst_ds.default_table_expiration_ms = src_ds.default_table_expiration_ms
    client.create_dataset(dst_ds, exists_ok=False)
    print(f"Created dataset {dst_dataset_ref} in location {src_ds.location}")

    # 4. List source items
    items = list(client.list_tables(src_dataset_ref))
    print(f"Found {len(items)} items in {src_dataset_ref}")

    regular_tables = [t.table_id for t in items if t.table_type == "TABLE"]
    views = [
        t.table_id
        for t in items
        if t.table_type in ("VIEW", "MATERIALIZED_VIEW")
    ]
    others = [
        t
        for t in items
        if t.table_type not in ("TABLE", "VIEW", "MATERIALIZED_VIEW")
    ]

    # 5. Parallelize regular table copies
    failures: list[str] = []
    if regular_tables:
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {
                pool.submit(
                    _copy_single_table,
                    src_project,
                    src_dataset,
                    dst_project,
                    dst_dataset,
                    table_id,
                ): table_id
                for table_id in regular_tables
            }
            for future in as_completed(futures):
                table_id = futures[future]
                try:
                    print(future.result())
                except Exception as exc:
                    msg = f"FAILED TABLE {table_id}: {exc}"
                    print(msg)
                    failures.append(msg)

    # 6. Parallelize view creation after tables exist
    if views:
        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {
                pool.submit(
                    _create_single_view,
                    src_project,
                    src_dataset,
                    dst_project,
                    dst_dataset,
                    table_id,
                ): table_id
                for table_id in views
            }
            for future in as_completed(futures):
                table_id = futures[future]
                try:
                    print(future.result())
                except Exception as exc:
                    msg = f"FAILED VIEW {table_id}: {exc}"
                    print(msg)
                    failures.append(msg)

    for item in others:
        print(f"Skipped unsupported/external type {item.table_type}: {item.table_id}")

    if failures:
        raise RuntimeError(
            f"Completed with {len(failures)} error(s):\n" + "\n".join(failures)
        )


if __name__ == "__main__":
    recreate_and_clone_dataset(
        src_project="idc-dev-etl",
        src_dataset="idc_v26_pub",
        dst_project="idc-dev-etl",
        dst_dataset="idc_v26_pub_gemini",
        max_workers=8,
    )
