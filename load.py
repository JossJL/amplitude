from dotenv import load_dotenv
import os
import boto3
import logging
from datetime import datetime
from pathlib import Path

# env variables
load_dotenv()

AWS_ACCESS_KEY = os.getenv('AWS_ACCESS_KEY')
AWS_SECRET_KEY = os.getenv('AWS_SECRET_KEY')
AWS_BUCKET_NAME = os.getenv('AWS_BUCKET_NAME')

# variables

data_directory = 'data'
logging_directory = 'logs/load'
timestamp = datetime.now().strftime('%Y-%m-%d_%H%M%S')
logging_filename = f'{logging_directory}/{timestamp}.log'
delete_data = False

# Create directory for logging
os.makedirs(logging_directory,exist_ok=True)

# Configure the logger
handlers=[
    logging.FileHandler(f"logs/amplitude_pipeline_{timestamp}.log"),  # Saves to file
    logging.StreamHandler()                        # Prints to terminal
]
logging.basicConfig(
    format = '%(asctime)s - %(levelname)s - %(message)s',
    level=logging.INFO,
    handlers=handlers
)

# Configure AWS client
s3_client = boto3.client(
    's3',
    aws_access_key_id = AWS_ACCESS_KEY,
    aws_secret_access_key = AWS_SECRET_KEY
)

# Loop through data

data_path = Path(data_directory)

for folder in data_path.iterdir():
    if folder.is_dir():
        logging.info(f"Processing Folder: {folder.name}")

        for file in os.listdir(folder):
            to_upload = f'{folder}/{file}'

            # Construct the authorized S3 destination path
            s3_key = f"python-import/{file}"

            try:
                s3_client.upload_file(to_upload,AWS_BUCKET_NAME,s3_key)

                logging.info(f'{file} successfully uploaded')

                if delete_data:
                    try:
                        # os.rmdir only deletes EMPTY folders. 
                        # If a file failed to upload and wasn't deleted, this safely fails 
                        # and leaves the folder intact!
                        os.rmdir(folder)
                        logging.info(f'Empty folder {folder.name} deleted')
                    except OSError as e:
                        logging.warning(f'Could not delete folder {folder.name} (it may not be empty): {e}')

            except Exception as e:
                logging.exception(e)