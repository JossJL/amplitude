import os
import logging
import boto3
from pathlib import Path
from botocore.exceptions import ClientError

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