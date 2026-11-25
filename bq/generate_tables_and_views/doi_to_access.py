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

# Generate the doi_to_access BQ tables from a file. This table enumerates the type of collections whose
# type is not Open. Collections listed in this table will have type Cr, Defaced or Redacted. Collections
# not listed have type Open.
#
import settings
import argparse
from bq.bq_utilities import read_json_to_dataframe, json_file_to_bq
from utilities.logging_config import successlogger, errlogger
from utilities.tcia_helpers_v4 import get_all_tcia_metadata

# Validate the type assignments
def validate_type(args, json_file_path):
    errors = 0

    # Validate that collections having type Cr, have CR license
    dfs = df[df['type'] == 'Defaced']
    for row in dfs.itertuples():
        collection_id = row.collection_id
        collection_data = \
            get_all_tcia_metadata(type='collections', query_param=f"slug={collection_id.lower().replace(' ', '-')}")['results'][0]
        success = False
        for download in collection_data['collection_downloads']:
            if 'Radiology Images' in download['download type'] and download['license']['label'].startswith('CC BY '):
                successlogger.info(collection_id)
                success = True
                break
        if not success:
            errors += 1
            errlogger.error(collection_id)

    # Validate that collections having type Cr, have CR license
    crs = df[df['type'] == 'Cr']
    for row in crs.itertuples():
        collection_id = row.collection_id
        collection_data = \
            get_all_tcia_metadata(type='collections', query_param=f"slug={collection_id.lower().replace(' ', '-')}")['results'][0]
        success = False
        for download in collection_data['collection_downloads']:
            if 'Radiology Images' in download['download type'] and download['license']['label'].startswith('CC BY-NC'):
                successlogger.info(collection_id)
                success = True
                break
        if not success:
            errors += 1
            errlogger.error(collection_id)

    # Validate that collections having type Redacted, have CR license
    rds = df[df['type'] == 'Redacted']
    for row in rds.itertuples():
        collection_id = row.collection_id
        try:
            collection_data = \
                get_all_tcia_metadata(type='collections', query_param=f"slug={collection_id.lower().replace(' ', '-')}")['results'][0]
        except Exception as exc:
            errlogger.error(f"No Collection Manager record found for {collection_id}")
            continue
        success = False
        try:
            for download in collection_data['collection_downloads']:
                if 'Radiology Images' in download['download type'] and download['license']['label'].startswith('NIH Controlled Data Access Policy'):
                    successlogger.info(collection_id)
                    success = True
                    break
        except Exception as exc:
            exit(-1)
        if not success:
            errors += 1
            errlogger.error(collection_id)

    return errors

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--spreadsheet_id', default = '1HqKVSjvfaX1IOrZYgkVtVmwuSj8iIjTt',
                        help='"id" portion of spreadsheet URL')
    parser.add_argument('--project', default='idc-dev-etl', help='BQ project')
    parser.add_argument('--bq_dataset_id', default=f'idc_v{settings.CURRENT_VERSION}_dev', help='BQ datasey')
    parser.add_argument('--table_id', default='doi_to_access', help='Table name to which to copy data')

    args = parser.parse_args()
    print('args: {}'.format(args))

    json_file_path = f"{settings.PROJECT_PATH}/bq/generate_tables_and_views/table_generation_jsons/doi_to_access.json"
    df = read_json_to_dataframe(json_file_path)
    errors = validate_type(args,df)
    if not errors:
        json_file_to_bq(args, json_file_path)
