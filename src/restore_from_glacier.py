#!/usr/bin/env python3

import argparse
import logging
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def restore_object(s3_client, bucket: str, key: str, days: int, dry_run: bool):
    try:
        # Check current restore status
        head = s3_client.head_object(Bucket=bucket, Key=key)
        restore_header = head.get('Restore')

        if restore_header is None:
            if dry_run:
                logging.info(f"[DRY-RUN] Would restore: {key}")
                return f"Would restore: {key}"
            response = s3_client.restore_object(
                Bucket=bucket,
                Key=key,
                RestoreRequest={'Days': days}
            )
            return f"Restoration initiated: {key}"

        elif 'ongoing-request="true"' in restore_header:
            return f"Restoration in-progress: {key}"
        else:
            return f"Restoration already complete: {key}"

    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == 'NoSuchKey':
            return f"Error - Object not found: {key}"
        return f"Error restoring {key}: {e}"


def main():
    parser = argparse.ArgumentParser(
        description="Restore objects from Glacier / Glacier Deep Archive"
    )
    parser.add_argument('--aws_access_key_id', required=True)
    parser.add_argument('--aws_secret_access_key', required=True)
    parser.add_argument('--bucket', required=True, help='S3 bucket name')
    parser.add_argument('--prefix', default='', help='Optional prefix to limit scope')
    parser.add_argument('--days', type=int, default=7, help='Number of days to restore for (default: 7)')
    parser.add_argument('--max-workers', type=int, default=50,
                        help='Maximum number of concurrent threads (default: 50, be careful with high values)')
    parser.add_argument('--dry-run', action='store_true', help='Show what would be done without making changes')
    parser.add_argument('--region', default='eu-west-1', help='AWS region (default: eu-west-1)')
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(message)s",
        stream=sys.stdout
    )
    logger = logging.getLogger(__name__)

    # Create session with explicit credentials (matching your previous request)
    session = boto3.Session(
        aws_access_key_id=args.aws_access_key_id,
        aws_secret_access_key=args.aws_secret_access_key
    )

    config = Config(
        signature_version='s3v4',
        retries={'max_attempts': 5, 'mode': 'standard'}
    )

    s3_client = session.client('s3', region_name=args.region, config=config)

    logger.info(f"Scanning bucket: {args.bucket}")
    if args.prefix:
        logger.info(f"Using prefix: {args.prefix}")
    if args.dry_run:
        logger.info("DRY-RUN mode enabled")

    # Use paginator for efficient listing
    paginator = s3_client.get_paginator('list_objects_v2')
    glacier_objects = []

    for page in paginator.paginate(Bucket=args.bucket, Prefix=args.prefix):
        for obj in page.get('Contents', []):
            if obj.get('StorageClass') in ('GLACIER', 'DEEP_ARCHIVE'):
                glacier_objects.append(obj['Key'])

    logger.info(f"Found {len(glacier_objects)} objects in Glacier/Deep Archive")

    if not glacier_objects:
        logger.info("No Glacier objects found.")
        return

    # Process with controlled concurrency
    with ThreadPoolExecutor(max_workers=args.max_workers) as executor:
        future_to_key = {
            executor.submit(
                restore_object, s3_client, args.bucket, key, args.days, args.dry_run
            ): key
            for key in glacier_objects
        }

        completed = 0
        for future in as_completed(future_to_key):
            completed += 1
            result = future.result()
            logger.info(result)

            # Progress indicator
            if completed % 10 == 0 or completed == len(glacier_objects):
                logger.info(f"Progress: {completed}/{len(glacier_objects)} objects processed")

    logger.info("Glacier restore job completed.")


if __name__ == "__main__":
    main()