from dotenv import load_dotenv
import os
from utils.helpers import logger_setup
from utils.extract import amplitude_api_extract
from utils.load import load_to_aws

if __name__ == "__main__":

    # env variables
    load_dotenv()

    #amp


    #aws
    AWS_ACCESS_KEY = os.getenv('AWS_ACCESS_KEY')
    AWS_SECRET_KEY = os.getenv('AWS_SECRET_KEY')
    AWS_BUCKET_NAME = os.getenv('AWS_BUCKET_NAME')

    # variables
    data_directory = 'data'

    logger_setup(logging_directory = 'logs')

    