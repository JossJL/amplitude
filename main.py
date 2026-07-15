from dotenv import load_dotenv
import os
from utils.helpers import logger_setup
from utils.extract import amplitude_api_extract
from utils.s3_check import compare_to_bucket
from utils.load import load_to_aws

if __name__ == "__main__":

    # env variables
    load_dotenv()

    #amp
    AMP_API_KEY = os.getenv("AMP_API_KEY")
    AMP_SECRET_KEY = os.getenv("AMP_SECRET_KEY")

    #aws
    AWS_ACCESS_KEY = os.getenv('AWS_ACCESS_KEY')
    AWS_SECRET_KEY = os.getenv('AWS_SECRET_KEY')
    AWS_BUCKET_NAME = os.getenv('AWS_BUCKET_NAME')

    # variables
    data_directory = 'data'

    # configure logging
    logger_setup(logging_directory = 'logs')

    # extract data from amplitude
    amplitude_api_extract(
        api_key = AMP_API_KEY,
        secret_key = AMP_SECRET_KEY,
        start_date = '2026-07-04',
        end_date = '2026-07-14',
        unzip = True,
        data_directory = data_directory
                          )

    # check data against s3
    files_for_s3 = compare_to_bucket(
        data_directory = data_directory,
        aws_access_key = AWS_ACCESS_KEY,
        aws_secret_key = AWS_SECRET_KEY,
        aws_bucket_name = AWS_BUCKET_NAME)


    # load to s3
    load_to_aws(
        pending_files = files_for_s3,
        aws_access_key = AWS_ACCESS_KEY,
        aws_secret_key = AWS_SECRET_KEY,
        aws_bucket_name = AWS_BUCKET_NAME,
        data_directory = data_directory,
        delete_data = True
    )
    