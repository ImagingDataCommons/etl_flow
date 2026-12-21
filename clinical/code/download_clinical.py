import io

from google.cloud import bigquery
from python_settings import settings
from os import path, mkdir, walk
import shutil
import requests
import hashlib

import settings as etl_settings
settings.configure(etl_settings)
assert settings.configured


if __name__ == "__main__":
    ref = {}
    # ref = {'ldct_and_projection_data':1}

    download_dir = '../downloads/downloads_' + str(settings.CURRENT_VERSION)
    print(download_dir)
    shutil.rmtree(download_dir, ignore_errors=True)
    mkdir(download_dir)

    client = bigquery.Client(project='idc-dev-etl')
    client = bigquery.Client()

    query = f"""
    SELECT DISTINCT idc_webapp_collection_id  
    FROM `{settings.DEV_PROJECT}.{settings.BQ_DEV_INT_DATASET}.collection_id_map` 
    ORDER BY `idc_webapp_collection_id`
    """

    job = client.query(query)
    # ref = {'cptac_ccrcc':1}


    if not ref:
        for row in job.result():
            ref[row['idc_webapp_collection_id']] = 1

    tbl = settings.DEV_PROJECT + '.' + settings.BQ_DEV_INT_DATASET + '.tcia_clinical_and_related_metadata'

    query = "select idc_collection_id, download_url, download_type  from `" + tbl + "` order by `idc_collection_id`, `download_url`"
    job = client.query(query)

    ndata = []
    for row in job.result():
        id = row['idc_collection_id']
        if id in ref:
            download_url = row['download_url']
            download_type = row['download_type']
            coldir = download_dir + '/' + id
            filename = download_url.split('/')[-1]
            if '?' in filename:
                filenameA = filename.split('?')
                filename = filenameA[0]
            if not path.isdir(coldir):
                mkdir(coldir)
            resp = requests.get(download_url)
            md5 = hashlib.md5(resp.content).hexdigest()

            with open(coldir + '/' + filename, 'wb') as f:
                f.write(resp.content)
            print(f'Processing {id}: {filename}')

            ndata.append(id + '\t' + filename + '\t' + download_type + '\n')

    fl = open(download_dir + "/summary.txt", "w+")
    fl.writelines(ndata)
    fl.close()
