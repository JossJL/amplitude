# Libraries

import os
import logging
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
import zipfile
import io
import requests
import gzip
import shutil

# variables

data_directory = 'data'
logging_directory = 'logs'
timestamp = datetime.now().strftime('%Y-%m-%d_%H%M%S')
logging_filename = f'{logging_directory}/{timestamp}.log'
days_to_pull = 3
# Switch to zip/unzip the gzipped hourly files
unzip = True

# Amplitude url for EU-based servers
base_url = "https://analytics.eu.amplitude.com/api/2/export"

# get .env variables
load_dotenv()
AMP_API_KEY = os.getenv("AMP_API_KEY")
AMP_SECRET_KEY = os.getenv("AMP_SECRET_KEY")

# Create directories for data & logging
os.makedirs(data_directory,exist_ok=True)
os.makedirs(logging_directory,exist_ok=True)

# Configure the logger
## You can use the logger to print messages! To do this you configure its handlers. Thanks Gemini!

handlers=[
    logging.FileHandler(f"logs/amplitude_pipeline_{timestamp}.log"),  # Saves to file
    logging.StreamHandler()                        # Prints to terminal
]
logging.basicConfig(
    format = '%(asctime)s - %(levelname)s - %(message)s',
    level=logging.INFO,
    handlers=handlers
)

# Check that environment variables configured
# ValueError() will throw an error and abor the script when the if state is True
if not AMP_API_KEY or not AMP_SECRET_KEY:
    logging.error("Missing API Key or Secret from .env - please configure before proceeding")
    raise ValueError("Missing API Key/Secret, Script will Abort")

# Due to 2 hour delay in data upload, we can work backwards and and take data from the previous day

yesterday = datetime.now(timezone.utc).date() - timedelta(days=1)
## This logic sets "yesterday" in utc time, which we will use as the end date parameter for the API call

# Start logging

logger=logging.getLogger()
logger.info(f"Starting extraction of previous 3 days of data from {yesterday.strftime('%Y-%m-%d')} backwards.")
logger.info(f"Target directory: {os.path.abspath(data_directory)}")
####print("Script run: accessing data")

# Start loop that gets data in day-sized chunks

for i in range(days_to_pull):
    target_date = yesterday - timedelta(days = i)
    date_str = target_date.strftime("%Y%m%d")

    # Format time to fit amplitude requirements
    start_period = f"{date_str}T00"
    end_period = f"{date_str}T23"

    logger.info(f"Day {i+1}/{days_to_pull}: Fetching {date_str} ({start_period} -> {end_period})")

    try:
        response = requests.get(
            base_url,
            params={"start": start_period, "end": end_period},
            auth=(AMP_API_KEY,AMP_SECRET_KEY),
            # stream = True means that only the HTTP headers are downloaded until a response code 200 is confirmed
            stream=True,
        )

        if response.status_code == 200:
            # create a path for each day
            path = os.path.join(data_directory, date_str)
            # create parent directories as open(path, 'wb') can't create the directories
            os.makedirs(path, exist_ok=True)
            with zipfile.ZipFile(io.BytesIO(response.content)) as zipped:
                # Loop through every item inside the downloaded zip file
                for member in zipped.infolist():
                    
                    # Look only for files - by excluding folders we can flatten the data directory
                    if not member.is_dir():
                        # os.path.basename strips out amplitude project name and extracts just the filename
                        filename = os.path.basename(member.filename)
                        target_file_path = os.path.join(path, filename)
                        
                        # Extract the file data directly into data/YYYYMMDD/filename
                        # open(FILE, 'wb') - this means "write binary" this is required for zipped files as otherwise it read the file as text, corrupting the file
                        with zipped.open(member) as source, open(target_file_path, 'wb') as target:
                            shutil.copyfileobj(source, target)
                            
                logger.info(f"Data Successfully Extracted and Flattened!! Folder = {path}")
            # if we want to unzip from .gz
            if unzip:
                logger.info(f"Unzip option is ON. Decompressing files in {path}...")
                
                for file in os.listdir(path):
                    if file.endswith('.json.gz'):
                        gz_file_path = os.path.join(path, file)
                        json_file_path = os.path.join(path, file[:-3])
                        
                        # Open the .gz file and stream its uncompressed data to a new .json file
                        with gzip.open(gz_file_path, 'rb') as f_in:
                            with open(json_file_path, 'wb') as f_out:
                                shutil.copyfileobj(f_in, f_out)
                                logger.debug(f"Files copied")
                        
                        # Delete the original .json.gz file to save space
                        os.remove(gz_file_path)
                        logger.debug(f"zipped files deleted")
                        
                logger.info(f"Successfully decompressed all files in {path} to raw .json")
            else:
                logger.info(f"Unzip option is OFF. Keeping files as .json.gz")
        else:
            api_message = response.text.strip()
            
            # Create a more descriptive log entry based on the specific code
            if response.status_code == 400:
                logger.error(f"HTTP 400 (Bad Request) for {date_str}. Message: {api_message}")
        
            
            elif response.status_code == 404:
                logger.warning(f"HTTP 404 (Not Found) for {date_str}. Message: {api_message}")

            
            elif response.status_code == 504:
                logger.error(f"HTTP 504 (Gateway Timeout) for {date_str}. Message: {api_message}")
            
            else:
                logger.error(f"Failed to fetch data for {date_str}. Status code: {response.status_code} - Message: {api_message}")
            
            print(f"API response failed with status {response.status_code}. Check logs for details.")

    except Exception as e:
        logger.exception(f"Unexpected error processing data for {date_str}: {e}")
