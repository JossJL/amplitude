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