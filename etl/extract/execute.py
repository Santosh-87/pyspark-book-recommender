import time
import os
import sys
import requests
import json
from zipfile import ZipFile
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))
from utility.utility import setup_logging, format_time


def download_zip_file(logger, url, output_dir):
    response = requests.get(url,stream=True)
    os.makedirs(output_dir, exist_ok=True)
    logger.debug("Downloading start")
    if response.status_code == 200:
        filename = os.path.join(output_dir, "downloaded.zip")
        with open(filename,"wb") as f:
            for chunk in response.iter_content(chunk_size=8192):
                if chunk:
                    f.write(chunk)
        logger.info(f"Downloaded zip file : {filename}")
        return filename
    else:
        logger.error("Unsuccessfull")
        raise Exception(f"Failed to download file. Status coe {response.status_code}")
    
def extract_zip_file(logger,zip_filename, output_dir):
    logger.info("Extracting the zip file")
    with ZipFile(zip_filename, "r") as zip_file:
        zip_file.extractall(output_dir)
    
    logger.info(f"Extracted files written to : {output_dir}")
    logger.info("Removing the zip file")
    os.remove(zip_filename)


if __name__ == "__main__":

    logger = setup_logging("extract.log")

    if len(sys.argv) < 2:
        logger.error("Extraction path is required")
        logger.error("Exame Usage:")
        logger.error("python3 execute.py /home/prajwal/Data/Extraction")
    else:
        try:
            logger.info("Starting Extraction Engine...")
            EXTRACT_PATH = sys.argv[1]
            KAGGLE_URL = "https://storage.googleapis.com/kaggle-data-sets/1004280/7595263/bundle/archive.zip?X-Goog-Algorithm=GOOG4-RSA-SHA256&X-Goog-Credential=gcp-kaggle-com%40kaggle-161607.iam.gserviceaccount.com%2F20250812%2Fauto%2Fstorage%2Fgoog4_request&X-Goog-Date=20250812T101636Z&X-Goog-Expires=259200&X-Goog-SignedHeaders=host&X-Goog-Signature=a585aa955cdfe113d724fa0236710a61ce7c0ba421974fc7f427e5fa574ee952ee9ce1b4c117c9c1d0fafbefbf0761d25c354616d4de15aa6d23a9b1ab8604bb56633a6920d102cfb78893845a7cf924142ac9d63c683486a2314e6770264a2913ad0921d02317ee14109b12a9f44cf87b65665edfbaa7a21bd66f951c8fad75c052d82f4d8ae2c6842d4dbee24bfdc59ef0666da315df859813fe85dce243bda0cbc096babae1fdc29a23a4c4b6a7a827bf42315db16c5d901f0fe23615aa93f1e4ae089bb318c9b0c187bfd466d2f9f2156485a1c8913e14999aced0f8fe532e070ffa262b8881c9b134207dfee1a45ea801960ace8e17105f578bf832e84c"
            start = time.time()
            
            zip_filename = download_zip_file(logger, KAGGLE_URL,EXTRACT_PATH)
            extract_zip_file(logger, zip_filename, EXTRACT_PATH)
            end = time.time()
            logger.info("Extraction Sucessfully Complete!!!")
            logger.info(f"Total time taken {format_time(end-start)}")

        except Exception as e:
            logger.error(f"Error: {e}")