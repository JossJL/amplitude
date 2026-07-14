import os
import logging
from dotenv import load_dotenv
from datetime import datetime # Needed to create the timestamp for your log file name

# import extract & load functions
from elfunctions import amplitude_api_extract, load_to_aws

if __name__ == "__main__":

    # env variables

    load_dotenv()

    # AMP
    AMP_API_KEY = os.getenv("AMP_API_KEY")
    AMP_SECRET_KEY = os.getenv("AMP_SECRET_KEY")

    # AWS
    AWS_ACCESS_KEY = os.getenv('AWS_ACCESS_KEY')
    AWS_SECRET_KEY = os.getenv('AWS_SECRET_KEY')
    AWS_BUCKET_NAME = os.getenv('AWS_BUCKET_NAME')

    # variables

    data_directory = 'data'
    logging_directory = 'logs'
    timestamp = datetime.now().strftime('%Y-%m-%d_%H%M%S')

    # configure the logger

        # create directory for logging
    os.makedirs(logging_directory,exist_ok=True)

    # use handlers to write logs to file and terminal simultaneously
    handlers=[
        logging.FileHandler(f"logs/amplitude_pipeline_{timestamp}.log"),  # Saves to file
        logging.StreamHandler()                        # Prints to terminal
    ]
    logging.basicConfig(
        format = '%(asctime)s - %(levelname)s - %(message)s',
        level=logging.INFO,
        handlers=handlers
    )

    # check .env

    if not all([AMP_API_KEY, AMP_SECRET_KEY, AWS_ACCESS_KEY, AWS_SECRET_KEY, AWS_BUCKET_NAME]):
        logging.error("Missing critical credentials in .env file!")
        raise ValueError("Environment variables missing. Aborting.")

    # extract the data

    logging.info("Starting data extraction")

    amplitude_api_extract(
        api_key = AMP_API_KEY,
        secret_key = AMP_SECRET_KEY,
        start_date = '2026-07-07',
        end_date = '2026-07-13',
        unzip = True,
        data_directory = data_directory
    )

    # load the data

    logging.info(f"Loading to s3 bucket {AWS_BUCKET_NAME}")

    load_to_aws(
        aws_access_key = AWS_ACCESS_KEY,
        aws_secret_key = AWS_SECRET_KEY,
        aws_bucket_name = AWS_BUCKET_NAME,
        data_directory = data_directory,
        delete_data = False
    )

