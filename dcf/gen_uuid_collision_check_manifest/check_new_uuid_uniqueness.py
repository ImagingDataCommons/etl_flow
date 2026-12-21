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


# Verify the uniqueness of new UUIDs in this version

import argparse
import settings
from google.cloud import bigquery
from utilities.bq_helpers import query_BQ, export_BQ_to_GCS, delete_BQ_Table
import requests
from time import  time,sleep
from utilities.logging_config import successlogger, progresslogger,errlogger, warninglogger
from multiprocessing import Process, Queue


def worker(input, args):
    headers = {'content-type': 'application/json'}
    url = "https://nci-crdc.datacommons.io//index/bulk/documents"
    for uuids, group in iter(input.get, 'STOP'):
        response = requests.post(url,headers=headers, json=uuids)
        response.raise_for_status()

        data = response.json()
        if data:
            errlogger.error(f'{args.id}: UUIDs are not unique: {data}')
        else:
            progresslogger.info(f'{args.id}: {group}')


def gen_revision_manifest(args):
    BQ_client = bigquery.Client()
    query= f"""
        SELECT uuid
        FROM `idc-dev-etl.idc_v{args.version}_dev.instance` 
        WHERE rev_idc_version = {args.version} AND excluded=False AND redacted=False
        ORDER BY uuid

    """

    # Get a list of new UUIDs
    uuids = [row['uuid'] for row in BQ_client.query(query)]

    num_processes = args.processes
    processes = []
    task_queue = Queue()

    # Start worker processes
    for process in range(num_processes):
        args.id = process + 1
        processes.append(
            Process(group=None, target=worker, args=(task_queue, args)))
        processes[-1].start()

    # Distribute the work across the task_queues
    n = 0
    while n < len(uuids):
        group = f'{n}-{n+args.per_process_batch-1}'
        task_queue.put((uuids[n: n+len(uuids)-1],group))
        n += args.per_process_batch

    progresslogger.info('Primary work distribution complete; {} blobs'.format(n))

    # Tell child processes to stop
    for i in range(num_processes):
        task_queue.put('STOP')

    # Wait for process to terminate
    for process in processes:
        print(f'Joining process: {process.name}, {process.is_alive()}')
        process.join()


if __name__ == '__main__':
    version = settings.CURRENT_VERSION
    parser = argparse.ArgumentParser()
    parser.add_argument('--version', default=version)
    parser.add_argument('--processes', default = 8)
    parser.add_argument('--per_process_batch', default=20)
    args = parser.parse_args()

    gen_revision_manifest(args)