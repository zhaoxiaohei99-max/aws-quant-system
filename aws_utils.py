import json
import logging
import boto3
from botocore.exceptions import ClientError, BotoCoreError

# Standard logging configuration
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
# Add a default handler if the application hasn't configured one yet.
if not logger.handlers:
    ch = logging.StreamHandler()
    formatter = logging.Formatter('%(asctime)s [%(levelname)s] %(message)s')
    ch.setFormatter(formatter)
    logger.addHandler(ch)

def get_ssm_parameter(parameter_name: str) -> str:
    """
    Read a SecureString parameter from AWS SSM Parameter Store (e.g., an API key).
    """
    logger.info(f"Requesting parameter from SSM Parameter Store: {parameter_name}")
    try:
        ssm_client = boto3.client('ssm', region_name='ap-northeast-1')
        response = ssm_client.get_parameter(
            Name=parameter_name,
            WithDecryption=True
        )
        value = response['Parameter']['Value']
        logger.info(f"✅ Successfully fetched SSM parameter: {parameter_name}")
        return value
    except ClientError as e:
        error_code = e.response['Error']['Code']
        logger.error(f"❌ Failed to fetch SSM parameter '{parameter_name}'. AWS error code: {error_code}")
        raise
    except BotoCoreError as e:
        logger.error(f"❌ AWS BotoCore error: {str(e)}")
        raise
    except Exception as e:
        logger.error(f"❌ Unexpected error while fetching SSM parameter: {str(e)}")
        raise

def upload_dict_to_s3(data_dict: dict, bucket_name: str, s3_file_key: str) -> bool:
    """
    Serialize a Python dictionary to JSON and upload it to an S3 bucket (in-memory).
    """
    logger.info(f"Uploading JSON payload to S3 -> s3://{bucket_name}/{s3_file_key}")
    try:
        json_string = json.dumps(data_dict, ensure_ascii=False, indent=2)
        s3_client = boto3.client('s3', region_name='ap-northeast-1')
        s3_client.put_object(
            Bucket=bucket_name,
            Key=s3_file_key,
            Body=json_string.encode('utf-8'),
            ContentType='application/json'
        )
        logger.info(f"✅ Successfully uploaded JSON to s3://{bucket_name}/{s3_file_key}")
        return True
    except ClientError as e:
        error_code = e.response['Error']['Code']
        logger.error(f"❌ S3 client error. Bucket: {bucket_name}, Key: {s3_file_key}, Error code: {error_code}")
        return False
    except TypeError as e:
        logger.error(f"❌ JSON serialization failed: {str(e)}")
        return False
    except Exception as e:
        logger.error(f"❌ Unexpected error during S3 upload: {str(e)}")
        return False

def download_dict_from_s3(bucket_name: str, s3_file_key: str) -> dict:
    """
    Read a JSON file from an S3 bucket via boto3 and deserialize it into a Python dict.
    
    :param bucket_name: S3 bucket name
    :param s3_file_key: Target object key in S3
    :return: Parsed dict on success; empty dict {} if not found or on error
    """
    logger.info(f"Downloading and reading JSON from S3 <- s3://{bucket_name}/{s3_file_key}")

    # ANSI color codes (reserved for optional terminal printing)
    RED = '\033[31m'
    RESET = '\033[0m'

    try:
        # Initialize S3 client
        s3_client = boto3.client('s3', region_name='ap-northeast-1')
        
        # Fetch S3 object
        response = s3_client.get_object(Bucket=bucket_name, Key=s3_file_key)
        
        # Read bytes and decode as UTF-8
        file_content = response['Body'].read().decode('utf-8')
        
        # Deserialize JSON string into a Python dict
        data_dict = json.loads(file_content)
        
        logger.info(f"✅ Successfully loaded JSON from s3://{bucket_name}/{s3_file_key}")
        return data_dict
        
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == 'NoSuchKey':
            logger.error(f"❌ S3 object not found: s3://{bucket_name}/{s3_file_key}")
        else:
            logger.error(f"❌ Failed to read S3 object. Bucket: {bucket_name}, Key: {s3_file_key}, Error code: {error_code}")
        return {}
        
    except json.JSONDecodeError as e:
        logger.error(f"❌ Failed to parse S3 object as JSON (invalid JSON?): {str(e)}")
        return {}
        
    except Exception as e:
        logger.error(f"❌ Unexpected error while downloading/parsing from S3: {str(e)}")
        return {}