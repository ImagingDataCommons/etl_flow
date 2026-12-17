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

"""
Validate that th idc-open-idc1-staging bucket holds the correct set of instance blobs
"""

import argparse
import json
import settings
from validate_idc_open_staging import check_all_instances


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--public_bucket', default='idc-open-idc1')
    parser.add_argument('--staging_bucket', default='idc-open-idc1-staging')
    parser.add_argument('--expected_blobs', default=f'{settings.LOG_DIR}/expected_blobs.txt', help='List of blobs names expected to be in above collections')
    parser.add_argument('--found_blobs', default=f'{settings.LOG_DIR}/found_blobs.txt', help='List of blobs names found in bucket')

    args = parser.parse_args()
    print(f'args: {json.dumps(args.__dict__, indent=2)}')
    check_all_instances(args)
