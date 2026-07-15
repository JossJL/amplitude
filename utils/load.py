import os
import logging
import boto3
from pathlib import Path
from botocore.exceptions import ClientError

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