import os
import logging
from datetime import datetime, timedelta, timezone
from dotenv import load_dotenv
import zipfile
import io
import requests
import gzip
import shutil

def amplitude_api_extract(api_key, secret_key, start_date, end_date, unzip, data_directory='data'):
    """
    Extracts daily data chunks from Amplitude between start_date and end_date.

    Arguments:

    api_key = Amplitude API Key
    secret_key = Amplitude API Secret
    start_date = day on which you want to start accessing data from
    end_date = day on which you want to end accessing data from
    unzip = unzip gzipped files
    data_directory = directory you want files to be downloaded to
    
    Expected date format: 'YYYY-MM-DD' (e.g., '2026-07-01')
    """
    logger = logging.getLogger()
    base_url = "https://analytics.eu.amplitude.com/api/2/export"

    
    # Ensure the parent data directory exists
    os.makedirs(data_directory, exist_ok=True)

    # Convert string dates into datetime objects so Python can do math on them
    start_dt = datetime.strptime(start_date, "%Y-%m-%d")
    end_dt = datetime.strptime(end_date, "%Y-%m-%d")
    
    # Calculate total days to loop through
    delta = end_dt - start_dt
    
    if delta.days < 0:
        logger.error("End date is before start date. Aborting extraction.")
        raise ValueError("end_date must be equal to or after start_date")

    logger.info(f"Starting Amplitude extraction from {start_date} to {end_date}.")
    logger.info(f"Target directory: {os.path.abspath(data_directory)}")

    # Loop through each day in the date range
    # +1 ensures we include the end_date itself in the pull
    for i in range(delta.days + 1):
        target_date = start_dt + timedelta(days=i)
        date_str = target_date.strftime("%Y%m%d")

        # Format time to fit amplitude requirements (Hourly chunks for the full day)
        start_period = f"{date_str}T00"
        end_period = f"{date_str}T23"

        logger.info(f"Fetching {date_str} ({start_period} -> {end_period})")

        try:
            response = requests.get(
                base_url,
                params={"start": start_period, "end": end_period},
                auth=(api_key, secret_key),
                stream=True,
            )

            if response.status_code == 200:
                # create a path for each day
                path = os.path.join(data_directory, date_str)
                os.makedirs(path, exist_ok=True)
                
                with zipfile.ZipFile(io.BytesIO(response.content)) as zipped:
                    # Loop through every item inside the downloaded zip file
                    for member in zipped.infolist():
                        if not member.is_dir():
                            filename = os.path.basename(member.filename)
                            target_file_path = os.path.join(path, filename)
                            
                            with zipped.open(member) as source, open(target_file_path, 'wb') as target:
                                shutil.copyfileobj(source, target)
                                
                    logger.info(f"Data Successfully Extracted and Flattened! Folder = {path}")
                
                # Unzip logic
                if unzip:
                    logger.info(f"Unzip option is ON. Decompressing files in {path}...")
                    for file in os.listdir(path):
                        if file.endswith('.json.gz'):
                            gz_file_path = os.path.join(path, file)
                            json_file_path = os.path.join(path, file[:-3]) # removes the .gz
                            
                            with gzip.open(gz_file_path, 'rb') as f_in:
                                with open(json_file_path, 'wb') as f_out:
                                    shutil.copyfileobj(f_in, f_out)
                            
                            os.remove(gz_file_path)
                            
                    logger.info(f"Successfully decompressed all files in {path} to raw .json")
                else:
                    logger.info(f"Unzip option is OFF. Keeping files as .json.gz")
                    
            else:
                api_message = response.text.strip()
                if response.status_code == 400:
                    logger.error(f"HTTP 400 (Bad Request) for {date_str}. Message: {api_message}")
                elif response.status_code == 404:
                    logger.warning(f"HTTP 404 (Not Found) for {date_str}. Message: {api_message}")
                elif response.status_code == 504:
                    logger.error(f"HTTP 504 (Gateway Timeout) for {date_str}. Message: {api_message}")
                else:
                    logger.error(f"Failed to fetch data for {date_str}. Status code: {response.status_code} - Message: {api_message}")

        except Exception as e:
            logger.exception(f"Unexpected error processing data for {date_str}: {e}")

    # Return the directory so the orchestrator knows where to point the AWS upload function later
    return data_directory