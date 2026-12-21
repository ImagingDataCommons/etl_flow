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



# Document whether each file in downloads/download_<version> is included in clinical data. Basically, is a
# file found in clinical_notes.json

import os
import json
import settings
from utilities.logging_config import successlogger, progresslogger, errlogger

if __name__ == "__main__":
    with open("../clinical_notes.json") as f:
        clinical_notes = json.load(f)

    not_found = []
    directory_path = f'../downloads/downloads_{settings.CURRENT_VERSION}'
    for root, dirs, files in os.walk(directory_path):
        dirs.sort()
        indent = len(root.split('/'))*"  "
        try:
            collection = root.split('/')[3]
        except:
            # Top level. No files
            continue
        if len(root.split('/')) >= 3:
            level = root.rsplit('/', 1)[1]
            progresslogger.info(f'{indent[2:]}{level}')
        try:
            clinical_notes_string = json.dumps(clinical_notes[collection])
        except:
            progresslogger.info(f'{indent}No clinical files for {level}')
            continue
        for filename in files:
            if clinical_notes_string.find(filename) == -1:
                full_path = os.path.join(root, filename)
                progresslogger.info(f'{indent}Not found: {full_path}')



