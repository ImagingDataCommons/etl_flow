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

# Copy {settings.DEV_PROJECT}}.idc_vxx dataset to the {settings.AH_PROJECT}.idc_vxx dataset
import settings
import argparse
import json
from utilities.logging_config import successlogger, progresslogger, errlogger
from bq.copy_tables.copy_dataset_gemini import recreate_and_clone_dataset


if __name__ == '__main__':
    breakpoint()    # Needs testing
    version = settings.CURRENT_VERSION
    parser = argparse.ArgumentParser()
    parser.add_argument('--version', default=settings.CURRENT_VERSION, help='IDC version number')
    parser.add_argument('--src_project', default=settings.DEV_PROJECT, help='Project from which tables are copied')
    parser.add_argument('--trg_project', default=settings.AH_PROJECT, help='Project to which tables are copied')
    parser.add_argument('--src_dataset', default=f'idc_v{version}_clinical', help='BQ dataset name')
    parser.add_argument('--trg_dataset', default=f'idc_v{version}_clinical', help='Clinical dataset name')
    args = parser.parse_args()

    progresslogger.info(f'args: {json.dumps(args.__dict__, indent=2)}')

    recreate_and_clone_dataset(
        args.src_project,
        args.src_dataset,
        args.trg_project,
        args.trg_dataset
    )

