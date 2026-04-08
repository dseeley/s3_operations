#!/usr/bin/env python3

import argparse
import logging
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError


def main():
    parser = argparse.ArgumentParser(
        description="Remove latest DeleteMarkers from an S3 bucket to restore deleted objects"
    )
    parser.add_argument('--aws_access_key_id', required=True, help='AWS Access Key ID')
    parser.add_argument('--aws_secret_access_key', required=True, help='AWS Secret Access Key')
    parser.add_argument('--bucket', required=True, help='S3 bucket name')
    parser.add_argument('--prefix', default='', help='Optional prefix to limit the scope')
    parser.add_argument('--region', default='eu-west-1', help='AWS region (default: eu-west-1)')
    parser.add_argument('--dry-run', action='store_true', help='Show what would be done without making changes')
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
    logger = logging.getLogger(__name__)

    # Create session with explicit credentials
    session = boto3.Session(
        aws_access_key_id=args.aws_access_key_id,
        aws_secret_access_key=args.aws_secret_access_key
    )

    config = Config(
        signature_version='s3v4',
        retries={'max_attempts': 5, 'mode': 'standard'}
    )

    s3_client = session.client('s3', region_name=args.region, config=config)

    logger.info(f"Starting processing of bucket: {args.bucket}")
    if args.prefix:
        logger.info(f"Using prefix filter: {args.prefix}")
    if args.dry_run:
        logger.info("DRY-RUN mode enabled - no changes will be made")

    paginator = s3_client.get_paginator('list_object_versions')
    page_iterator = paginator.paginate(Bucket=args.bucket, Prefix=args.prefix)

    restored_count = 0

    for page in page_iterator:
        for marker in page.get('DeleteMarkers', []):
            if marker.get('IsLatest', False):
                key = marker['Key']
                version_id = marker['VersionId']

                if args.dry_run:
                    logger.info(f"Would restore: {key} (delete marker version: {version_id})")
                    restored_count += 1
                    continue

                try:
                    s3_client.delete_object(Bucket=args.bucket, Key=key, VersionId=version_id)
                    logger.info(f"Restored: {key}")
                    restored_count += 1
                except ClientError as e:
                    logger.error(f"Failed to remove delete marker for {key}: {e}")

    logger.info(f"Completed. {restored_count} delete marker(s) processed.")


if __name__ == "__main__":
    main()