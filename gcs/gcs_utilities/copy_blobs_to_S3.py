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

from google.cloud import bigquery, storage
from utilities.logging_config import successlogger, progresslogger, errlogger
import settings
import os

import boto3


def copy_blobs(gcs_bucket_name, s3_bucket_name, blob_names):
    os.environ["AWS_ACCESS_KEY_ID"] = settings.AWS_ACCESS_KEY_ID
    os.environ["AWS_SECRET_ACCESS_KEY"] = settings.AWS_SECRET_ACCESS_KEY

    gcs = storage.Client()
    s3 = boto3.client('s3')
    gcs_bucket = gcs.bucket(gcs_bucket_name)
    # Get list of previously deleted blobs
    dones = set(open(f'{successlogger.handlers[0].baseFilename}').read().splitlines())
    for blob_name in blob_names:
        if blob_name not in dones:
            try:
                src_blob = gcs_bucket.blob(blob_name)
                with  src_blob.open("rb") as gcs_stream:
                    s3.upload_fileobj(gcs_stream, s3_bucket_name, blob_name)
                successlogger.info(blob_name)
            except Exception as e:
                print(f"Error copying instance {blob_name}: {e}")


if __name__ == "__main__":
    gcs_bucket_name = 'idc-open-cr'
    s3_bucket_name = 'idc-open-data-cr'
    blob_names = ['0002918f-4f1d-462f-91b7-06539975268d/6df7f375-5680-4425-8836-92b90fda7edc.dcm']
    copy_blobs(gcs_bucket_name, s3_bucket_name, blob_names)