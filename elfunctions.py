import os
import logging
from datetime import datetime, timedelta, timezone
import zipfile
import io
import requests
import gzip
import shutil
import boto3
from pathlib import Path
from botocore.exceptions import ClientError

def amplitude_api_extract(api_key, secret_key, start_date, end_date, unzip, data_directory='data'):
    """
    Extracts daily data chunks from Amplitude between start_date and end_date.

    Args:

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


def compare_to_bucket(data_directory, aws_access_key, aws_secret_key, aws_bucket_name):
    """
    Scans the local directory and compares it against the S3 bucket.
    Returns a list of tuples: [(local_file_path, s3_target_key), ...] for missing files.
    """
    logger = logging.getLogger()
    logger.info("Starting delta check against AWS S3...")
    
    s3_client = boto3.client(
        's3',
        aws_access_key_id=aws_access_key,
        aws_secret_access_key=aws_secret_key
    )

    data_path = Path(data_directory)
    pending_files = []

    if not data_path.exists():
        logger.warning(f"Directory {data_directory} does not exist. No files to check.")
        return pending_files

    for folder in data_path.iterdir():
        if folder.is_dir():
            for file in os.listdir(folder):
                local_path = f'{folder}/{file}'
                s3_key = f"python-import/{file}"

                # Check if it exists in S3
                try:
                    s3_client.head_object(Bucket=aws_bucket_name, Key=s3_key)
                    logger.debug(f"SKIPPING: {file} already in S3.")
                except ClientError as e:
                    if e.response['Error']['Code'] == '404':
                        # File is missing in S3, add to our pending list!
                        pending_files.append((local_path, s3_key))
                        logger.info(f"QUEUED: {file} needs to be uploaded.")
                    else:
                        logger.error(f"Error checking {file}: {e}")
                        
    logger.info(f"Delta check complete. Found {len(pending_files)} files to upload.")
    return pending_files

def load_to_aws(pending_files: list, aws_access_key: str, aws_secret_key: str, aws_bucket_name: str, data_directory: str, delete_data=False):
    """
    Uploads local files to S3. 
    
    Checks if the file already exists in S3 before uploading.

    Arguments:

    aws_access_key (str) = AWS access Key
    aws_secret_key (str) = AWS API Secret
    aws_bucket_name (str) = AWS s3 bucket name
    data_directory (str) = directory where files to be uploaded exist
    delete_data (bool, optional) = if true - delete json files

    Returns:
        None
    """
    logger = logging.getLogger()
    logger.info("Initiating AWS S3 Upload sequence...")
    
    s3_client = boto3.client(
        's3',
        aws_access_key_id=aws_access_key,
        aws_secret_access_key=aws_secret_key
    )

    data_path = Path(data_directory)

    # We use a set to keep track of which folders we touched, so we can clean them up later
    loaded_folders = set()

    for local_path, s3_key in pending_files:
        try:
            s3_client.upload_file(local_path, aws_bucket_name, s3_key)
            logger.info(f"UPLOADED: {s3_key}")
            
            # Record the parent folder for cleanup
            loaded_folders.add(os.path.dirname(local_path))

            if delete_data:
                os.remove(local_path)
                logger.debug(f"Deleted local file: {local_path}")
                
        except Exception as e:
            logger.exception(f"Failed to upload {local_path}: {e}")

    # Cleanup empty folders
    if delete_data:
        for folder in loaded_folders:
            try:
                os.rmdir(folder)
                logger.info(f"Empty folder {folder} deleted")
            except OSError:
                logger.debug(f"Folder {folder} not empty, skipping deletion.")
                
    logger.info("AWS S3 Upload sequence complete.")

def load_to_aws2(pending_files, aws_access_key, aws_secret_key, aws_bucket_name, delete_data=False):
    """
    Takes a list of file tuples and uploads them to S3.
    """
    logger = logging.getLogger()
    
    if not pending_files:
        logger.info("No files pending upload. Skipping AWS Load phase.")
        return

    logger.info(f"Initiating upload of {len(pending_files)} files to S3...")
    
    s3_client = boto3.client(
        's3',
        aws_access_key_id=aws_access_key,
        aws_secret_access_key=aws_secret_key
    )

    # We use a set to keep track of which folders we touched, so we can clean them up later
    touched_folders = set()

    for local_path, s3_key in pending_files:
        try:
            s3_client.upload_file(local_path, aws_bucket_name, s3_key)
            logger.info(f"UPLOADED: {s3_key}")
            
            # Record the parent folder for cleanup
            touched_folders.add(os.path.dirname(local_path))

            if delete_data:
                os.remove(local_path)
                logger.debug(f"Deleted local file: {local_path}")
                
        except Exception as e:
            logger.exception(f"Failed to upload {local_path}: {e}")

    # Cleanup empty folders
    if delete_data:
        for folder in touched_folders:
            try:
                os.rmdir(folder)
                logger.info(f"Empty folder {folder} deleted")
            except OSError:
                logger.debug(f"Folder {folder} not empty, skipping deletion.")
                
    logger.info("AWS S3 Upload sequence complete.")

    # Check if the directory actually exists before trying to loop through it
    if not data_path.exists():
        logger.error(f"Directory {data_directory} does not exist. Nothing to upload.")
        return

    for folder in data_path.iterdir():
        if folder.is_dir():
            logger.info(f"Processing Folder: {folder.name}")

            for file in os.listdir(folder):
                to_upload = f'{folder}/{file}'
                s3_key = f"python-import/{file}"

                # Before uploading to s3 - check if we already have these files in our bucket
                file_exists = False
                try:
                    s3_client.head_object(Bucket=aws_bucket_name, Key=s3_key)
                    file_exists = True # If the above line doesn't fail, the file exists!
                except ClientError as e:
                    # If the error code is 404, the file doesn't exist. This is what we want.
                    if e.response['Error']['Code'] == '404':
                        file_exists = False
                    else:
                        # If it's a 403 (Forbidden) or something else, log it and move on
                        logger.error(f"Error checking if {file} exists: {e}")
                        continue 

                # Upload the non-existent files
                if file_exists:
                    logger.info(f"SKIPPED: {file} already exists in S3 bucket.")
                else:
                    try:
                        s3_client.upload_file(to_upload, aws_bucket_name, s3_key)
                        logger.info(f"UPLOADED: {file} successfully uploaded to S3.")
                    except Exception as e:
                        logger.exception(f"Failed to upload {file}: {e}")
                        continue # Skip the deletion step if upload failed

                # Delete raw data files if they've been uploaded to s3
                if delete_data:
                    try:
                        os.remove(to_upload)
                        logger.debug(f"Deleted local file: {to_upload}")
                    except OSError as e:
                        logger.warning(f"Could not delete file {to_upload}: {e}")
            
            # After checking all files in the folder, try to delete the folder itself
            if delete_data:
                try:
                    # os.rmdir only works if the folder is completely empty
                    os.rmdir(folder)
                    logger.info(f'Empty folder {folder.name} deleted')
                except OSError as e:
                    logger.warning(f'Could not delete folder {folder.name} (it may not be empty): {e}')

    logger.info("AWS S3 Upload sequence complete.")