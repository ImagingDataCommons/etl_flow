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

#### This is the first step in populating a DICOM store ####
# We populate three buckets with all the instances in a version.
# These buckets correspond to data in the GCS idc-open-data, idc-open-cr
# and idc-open-idc1 buckets.

# For this purpose, we maintain three buckets in the nci-idc-bigquery-data project:
#  dicom_store_import_idc-open-data
#  dicom_store_import_idc-open-cr
#  dicom_store_import_idc-open-idc1
#
# To revise a bucket for a new IDC version:
# - rename blobs. A blob has a new name if the blob is not new but its series is revised.
#   In this case the blob having the previous series UUID is effectively moved (copied, then deleted) to a
#   name with the new series UUID, but existing instance UUID
# - add new or revised blobs
# - remove any instance versions that were in the previous version but are now retired.
#
# The bucket dicom_store_import_idc-open-data bucket can be used by Google to populate
# their DICOM store.
#
# Note that, for yet unexplained reasons, the process can
# fail to copy some instances to the target bucket. Therefore,
# this process should be rerun until the bucket is fully populated.
#
## Note: This script should typically be run with processes=512 and batch=100.
## This requires a 16 core machine also will need to up the number of allowed
## open files, e.g.:
## ulimit -n 4000


import sys
import argparse
from googleapiclient import discovery
from google.api_core.exceptions import Conflict, TooManyRequests, ServiceUnavailable, NotFound
#from step2_import_bucket import import_buckets
from utilities.logging_config import successlogger, progresslogger, errlogger
import settings
from google.cloud import storage, bigquery
from multiprocessing import Process, Queue
from time import  sleep


def build_dones_table(args):
    # Construct a BigQuery client object.
    client = bigquery.Client()

    schema = [
            bigquery.SchemaField("blob_id", "STRING"),
    ]

    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV, skip_leading_rows=0, autodetect=True, schema=schema, \
            write_disposition='WRITE_TRUNCATE'
    )

    with open(successlogger.handlers[0].baseFilename, "rb") as source_file:
        job = client.load_table_from_file(source_file, args.dones_table_id, job_config=job_config)

    job.result()  # Waits for the job to complete.

    table = client.get_table(args.dones_table_id)  # Make an API request.
    print(
        "Loaded {} rows and {} columns to {}".format(
            table.num_rows, len(table.schema), args.dones_table_id
        )
    )
    return table.num_rows


# Delete retired instance from bucket
def delete_instances(args, client, uids, n):
    try:
        done = 0
        dst_bucket = client.bucket(args.import_bucket_name)
        for row in uids:
            dst_blob_id = row['dst_blob_id']
            BUCKET_TRIES = 10
            for i in range(BUCKET_TRIES):
                dst_blob = dst_bucket.blob(dst_blob_id)
                try:
                    dst_blob.delete()
                    successlogger.info(f'{dst_blob_id}')
                    break
                except TooManyRequests as exc0:
                    errlogger.warning(
                        f"p{args.id}: Blob: Too many requests: {repr(exc0)};  {exc0}")
                    sleep(1)
                except ServiceUnavailable as exc0:
                    errlogger.warning(
                        f"p{args.id}: Blob: Service unavailable: {repr(exc0)};  {exc0}")
                    sleep(1)
                except NotFound as exc:
                    errlogger.error(
                        f"p{args.id}: Blob: Source blob {row['bucket']}/{dst_blob_id} not found")
                    break
            if i == BUCKET_TRIES:
                errlogger.error(
                    f"p{args.id}: Failed to create bucket)")

            done += 1
        progresslogger.info(f"p{args.id}: {done + n}of{len(uids) + n}")
    except Exception as exc2:
        # breakpoint()
        errlogger.error(f'p{args.id}: copy: exception type: {repr(exc2)}; {exc2}; row = {row}')
    return

def deleter(input, args):
    client = storage.Client()
    for uids, n in iter(input.get, 'STOP'):
        try:
            delete_instances(args, client, uids, n)
        except Exception as exc3:
            # breakpoint()
            errlogger.error(f'p{args.id}: worker, exception type: {repr(exc3)} exception {exc3}')
    return

def remove_deleted_blobs(args):
    client = bigquery.Client()
    dones = build_dones_table(args)
    query = f"""
WITH
  deleted_instances AS (
    SELECT DISTINCT CONCAT(se_uuid, '/', i_uuid, '.dcm') dst_blob_id
    FROM `{settings.DEV_PROJECT}.idc_v{args.version}_dev.all_joined_public`
    WHERE se_final_idc_version = {args.version -1 } 
    ORDER BY dst_blob_id
  )
    SELECT deleted_instances.dst_blob_id
    FROM deleted_instances
    LEFT JOIN {args.dones_table_id} dones
    ON deleted_instances.dst_blob_id = dones.blob_id
    WHERE dones.blob_id IS Null
    ORDER BY blob_id 
    """

    query_job = client.query(query)
    result = query_job.result()
    destination = query_job.destination
    destination = client.get_table(destination)

    progresslogger.info(f'p{0}: {dones} of {dones+destination.num_rows} completed')

    num_processes = args.processes
    processes = []
    task_queue = Queue()
    # Start worker processes
    for process in range(num_processes):
        args.id = process + 1
        processes.append(
            Process(group=None, target=deleter, args=(task_queue, args)))
        processes[-1].start()

    # Populate the staging bucket
    n = dones
    for page in client.list_rows(destination, page_size=args.batch).pages:
        uuids = [{'dst_blob_id':row.dst_blob_id} \
            for row in page]
        if uuids:
            task_queue.put((uuids,n))
        n += args.batch

    # Tell child processes to stop
    for i in range(num_processes):
        task_queue.put('STOP')

    # Wait for process to terminate
    for process in processes:
        progresslogger.info(f'Joining process: {process.name}, {process.is_alive()}')
        process.join()



# Populate a bucket with instances to be inserted in the DICOM store
def add_instances(args, client, uids, n):
    try:
        done = 0
        dst_bucket = client.bucket(args.import_bucket_name)
        for row in uids:
            src_blob_id = row['src_blob_id']
            dst_blob_id = row['dst_blob_id']
            BUCKET_TRIES = 10
            for i in range(BUCKET_TRIES):
                try:
                    src_bucket = client.bucket(row['bucket'])
                    src_blob = src_bucket.blob(src_blob_id)
                    break
                except AttributeError as exc:
                    errlogger.warning(
                        f"p{args.id}: Trying to create bucket: {exc}; attempt {i}\n")
                    sleep(1)
                except TooManyRequests as exc:
                    errlogger.warning(
                        f"p{args.id}: Blob: Too many requests: {repr(exc)};  {exc}\n")
                    sleep(1)
                except ServiceUnavailable as exc:
                    errlogger.warning(
                        f"p{args.id}: Blob: Service unavailable: {repr(exc)};  {exc}\n")
                    sleep(1)
            if i == BUCKET_TRIES:
                errlogger.error(
                    f"p{args.id}: Failed to create bucket)")
                break

            dst_blob = dst_bucket.blob(dst_blob_id)
            rewrite_token = False
            while True:
                try:
                    rewrite_token, bytes_rewritten, total_bytes = dst_blob.rewrite(
                        src_blob, token=rewrite_token
                    )
                    if not rewrite_token:
                        successlogger.info(f'{dst_blob_id}')
                        break
                except AttributeError as exc:
                    errlogger.warning(
                        f"p{args.id}: Trying to create bucket: {exc}; attempt {i}\n")
                    sleep(1)
                except TooManyRequests as exc0:
                    errlogger.warning(
                        f"p{args.id}: Blob: Too many requests: {repr(exc0)};  {exc0}")
                    sleep(1)
                except ServiceUnavailable as exc0:
                    errlogger.warning(
                        f"p{args.id}: Blob: Service unavailable: {repr(exc0)};  {exc0}")
                    sleep(1)
                except NotFound as exc:
                    errlogger.error(
                        f"p{args.id}: Blob: Source blob {row['bucket']}/{src_blob_id} not found")
                    break

                    break
            done += 1
        progresslogger.info(f"p{args.id}: {done + n}of{len(uids) + n}")
    except Exception as exc2:
        # breakpoint()
        errlogger.error(f'p{args.id}: copy: exception type: {repr(exc2)}; {exc2}; row = {row}')
    return


def adder(input, args):
    client = storage.Client()
    for uids, n in iter(input.get, 'STOP'):
        try:
            add_instances(args, client, uids, n)
        except Exception as exc3:
            # breakpoint()
            errlogger.error(f'p{args.id}: worker, exception type: {repr(exc3)} exception {exc3}')
    return


def add_new_revised_blobs(args):
    client = bigquery.Client()
    dones = build_dones_table(args)

    # query = f"""
# WITH
#   revised_instances AS (
#     SELECT se_uuid, i_uuid
#     FROM `{settings.DEV_PROJECT}.idc_v{args.version}_dev.all_joined_public_and_current`
#     WHERE se_rev_idc_version = {args.version} AND i_rev_idc_version <> {args.version}
#     ORDER BY collection_id
#   ),
#   previous_se_uuid AS (
#     SELECT DISTINCT ajp.se_uuid, ajp.i_uuid
#     FROM `{settings.DEV_PROJECT}.idc_v{args.version}_dev.all_joined_public` ajp
#     JOIN revised_instances
#       ON ajp.i_uuid = revised_instances.i_uuid
#     WHERE se_final_idc_version = {args.version - 1}
#   ),
#   all_instances AS (
#     SELECT ajpc.*, psu.se_uuid previous_se_uuid
#     FROM `{settings.DEV_PROJECT}.idc_v{args.version}_dev.all_joined_public_and_current` ajpc
#     LEFT JOIN previous_se_uuid psu
#       ON ajpc.i_uuid = psu.i_uuid
#     WHERE se_rev_idc_version = {args.version}
#   ),
#   alls AS (
#         SELECT
#          IF(not {args.merged},
#             # The instance is unchanged but its series has changed so the blob must be copied from the previous blob
#             # but renamed
#             IF(i_rev_idc_version <> {args.version} ,
#                 CONCAT(previous_se_uuid, '/', i_uuid, '.dcm') ,
#             #else
#                 CONCAT(se_uuid, '/', i_uuid, '.dcm')),
#         #else
#             CONCAT(se_uuid, '/', i_uuid, '.dcm')) src_blob_id,
#
#          CONCAT(se_uuid, '/', i_uuid, '.dcm') dst_blob_id,
#
#         # If this series and instance are new/revised in this version and we
#         # have not merged new instances into dev buckets, then it should be copied from a staging bucket
#         IF(i_rev_idc_version = {args.version} and not {args.merged},
#             # We use the premerge url prefix
#             CONCAT('idc_v', {args.version},
#                 '_',
#                 i_source,
#                 '_',
#                 REPLACE(REPLACE(LOWER(collection_id),'-','_'), ' ','_')
#                 ),
#
#         #else
#             # This instance is not new so use the public GCS bucket
#             pub_gcs_bucket) bucket
#         FROM
#           all_instances
#         WHERE pub_gcs_bucket = '{args.pub_gcs_bucket}'
#         {f"AND collection_id IN {args.collections}" if args.collections else ""}
#     )
#     SELECT alls.*
#     FROM alls
#     LEFT JOIN {args.dones_table_id} dones
#     ON alls.dst_blob_id = dones.blob_id
#     WHERE dones.blob_id IS Null
#     ORDER BY blob_id
#     """

    query = f"""
SELECT
     IF(source='idc',
        REGEXP_REPLACE(ingestion_url, r'^[^/]*/[^/]*/', ''),
        CONCAT(se_uuid, '/', i_uuid, '.dcm')
     ) src_blob_id,
     CONCAT(se_uuid, '/', i_uuid, '.dcm') dst_blob_id,

    # We use the premerge url prefix
    IF(source='idc',
        SPLIT(ingestion_url, '/')[1],
        CONCAT('idc_v', {args.version}, 
            '_',
            i_source,
            '_',
            REPLACE(REPLACE(LOWER(collection_id),'-','_'), ' ','_')
            ) 
    ) bucket
FROM `{settings.DEV_PROJECT}.idc_v{args.version}_dev.all_joined_public_and_current` ajpac
LEFT JOIN {args.dones_table_id} dones
ON ajpac.dst_blob_id = dones.blob_id
WHERE dones.blob_id IS Null
AND i_rev_idc_version = {args.version}
AND pub_gcs_bucket = '{args.dicom_store_import_bucket_name}'
{f"AND collection_id IN {args.collections}" if args.collections else ""}
ORDER BY collection_id, src_blob_id
"""

    query_job = client.query(query)
    result = query_job.result()
    destination = query_job.destination
    destination = client.get_table(destination)

    progresslogger.info(f'p{0}: {dones} of {dones + destination.num_rows} completed')

    num_processes = args.processes
    processes = []
    task_queue = Queue()
    # Start worker processes
    for process in range(num_processes):
        args.id = process + 1
        processes.append(
            Process(group=None, target=adder, args=(task_queue, args)))
        processes[-1].start()

    # Populate the staging bucket
    n = dones
    for page in client.list_rows(destination, page_size=args.batch).pages:
        uuids = [{'src_blob_id': row.src_blob_id, 'dst_blob_id': row.dst_blob_id, 'bucket': row.bucket} \
                 for row in page]
        if uuids:
            task_queue.put((uuids, n))
        n += args.batch

    # Tell child processes to stop
    for i in range(num_processes):
        task_queue.put('STOP')

    # Wait for process to terminate
    for process in processes:
        progresslogger.info(f'Joining process: {process.name}, {process.is_alive()}')
        process.join()


# Rename blobs whose name (the series_uuid part) has changed.
def rename(args, client, renames, n):
    try:
        done = 0
        dst_bucket = client.bucket(args.dicom_store_import_bucket_name)
        for row in renames:
            old_blob_name = row['old_blob_name']
            BUCKET_TRIES = 10
            for i in range(BUCKET_TRIES):
                old_blob = dst_bucket.blob(old_blob_name)
                try:
                    new_blob = dst_bucket.rename_blob(old_blob, new_name=row['new_blob_name'])
                    successlogger.info(old_blob_name)
                    break
                except TooManyRequests as exc0:
                    errlogger.warning(
                        f"p{args.id}: Blob: Too many requests: {repr(exc0)};  {exc0}")
                    sleep(1)
                except ServiceUnavailable as exc0:
                    errlogger.warning(
                        f"p{args.id}: Blob: Service unavailable: {repr(exc0)};  {exc0}")
                    sleep(1)
                except NotFound as exc:
                    errlogger.error(
                        f"p{args.id}: Blob: Source blob {row['bucket']}/{old_blob_name} not found")
                    break
            if i == BUCKET_TRIES:
                errlogger.error(
                    f"p{args.id}: Failed to create bucket)")

            done += 1
        progresslogger.info(f"p{args.id}: {done + n}of{len(renames) + n}")
    except Exception as exc2:
        # breakpoint()
        errlogger.error(f'p{args.id}: copy: exception type: {repr(exc2)}; {exc2}; row = {row}')
    return

def renamer(input, args):
    client = storage.Client()
    for renames, n in iter(input.get, 'STOP'):
        try:
            rename(args, client, renames, n)
        except Exception as exc3:
            # breakpoint()
            errlogger.error(f'p{args.id}: worker, exception type: {repr(exc3)} exception {exc3}')
    return

def rename_blobs(args):
    client = bigquery.Client()
    dones = build_dones_table(args)
    query = f"""
WITH old_names as (
SELECT DISTINCT se_uuid, i_uuid 
FROM `idc-dev-etl.{settings.BQ_DEV_INT_DATASET}.all_joined_public 
WHERE se_final_idc_version = {settings.PREVIOUS_PREVIOUS_VERSION} AND i_final_idc_version=0 AND  i_init_idc_version != {settings.PREVIOUS_VERSION}
),
new_names as (
SELECT DISTINCT se_uuid, i_uuid FROM `idc-dev-etl.{settings.BQ_DEV_INT_DATASET}.all_joined_public`
WHERE se_rev_idc_version = 25 and i_final_idc_version=0 and i_init_idc_version != 25
)
select CONCAT(ons.se_uuid,'/',ons.i_uuid,'.dcm') old_name, CONCAT(nns.se_uuid,'/',nns.i_uuid,'.dcm') new_name
from old_names ons
join new_names nns
ON old_names.i_uuid = new_names.i_uuid
order by old_name
"""

    query_job = client.query(query)
    result = query_job.result()
    destination = query_job.destination
    destination = client.get_table(destination)

    progresslogger.info(f'p{0}: {dones} of {dones+destination.num_rows} completed')

    num_processes = args.processes
    processes = []
    task_queue = Queue()
    # Start worker processes
    for process in range(num_processes):
        args.id = process + 1
        processes.append(
            Process(group=None, target=deleter, args=(task_queue, args)))
        processes[-1].start()

    # Populate the staging bucket
    n = dones
    for page in client.list_rows(destination, page_size=args.batch).pages:
        renames = [{'old_name':row.old_name, 'new_name':row.new_name} \
            for row in page]
        if renames:
            task_queue.put((renames,n))
        n += args.batch

    # Tell child processes to stop
    for i in range(num_processes):
        task_queue.put('STOP')

    # Wait for process to terminate
    for process in processes:
        progresslogger.info(f'Joining process: {process.name}, {process.is_alive()}')
        process.join()


def populate_buckets(args):
    for suffix in [
        'idc-open-idc1',
        'idc-open-cr',
        'idc-open-data'
    ]:
        args.dicom_store_import_bucket_name = f'dicom_store_import_v{args.version}_{suffix}'
        # args.pub_gcs_bucket = args.import_bucket_name
        add_new_revised_blobs(args)
        rename_blobs(args)
        remove_deleted_blobs(args)

if __name__ == '__main__':
    version = settings.CURRENT_VERSION
    parser = argparse.ArgumentParser()
    parser.add_argument('--version', default=version)
    parser.add_argument('--client', default=storage.Client())
    parser.add_argument('--collections', default=(), help='Collections to include. If empty, include all collections')
    parser.add_argument('--bucket_project', default='nci-idc-bigquery-data', help='Project in which to build buckets')
    parser.add_argument('--processes', default=1)
    parser.add_argument('--batch', default=100)
    parser.add_argument('--dones_table_id', default='idc-dev-etl.whc_dev.step1_dones', help='BQ table from which to import dones')
    parser.add_argument('--log_dir', default=settings.LOG_DIR)
    args = parser.parse_args()
    args.id = 0 # Default process ID
    progresslogger.info(f"{args}")

    populate_buckets(args)