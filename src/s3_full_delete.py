'''
Program:      s3_full_delete.py
Program finds S3 objects with delete markers and deletes ALL versions
of those objects (including versions spanning multiple pages).
Uses batch delete_objects() calls for efficiency.
Be very careful running this code!
'''

import argparse
import boto3
from botocore.config import Config
from concurrent.futures import ThreadPoolExecutor, as_completed
import time
import sys

BATCH_SIZE = 1000

def format_bytes(size_bytes):
    """Convert bytes to human readable MB/GB."""
    if size_bytes < 1024 * 1024:
        return f"{size_bytes / 1024:.1f} KB"
    elif size_bytes < 1024 * 1024 * 1024:
        return f"{size_bytes / (1024 * 1024):.2f} MB"
    else:
        return f"{size_bytes / (1024 * 1024 * 1024):.3f} GB"

def clean_key(s3_client, bucket_name, key, dry_run=False):
    """List all versions/delete markers for a key.
    In dry-run mode: only count and report.
    Otherwise: perform batch deletion.
    """
    versions_to_delete = []
    try:
        paginator = s3_client.get_paginator('list_object_versions')
        pages = paginator.paginate(Bucket=bucket_name, Prefix=key)

        for page in pages:
            for version in page.get('Versions', []):
                if version['Key'] == key:
                    versions_to_delete.append({
                        'Key': key,
                        'VersionId': version['VersionId']
                    })

            for marker in page.get('DeleteMarkers', []):
                if marker['Key'] == key:
                    versions_to_delete.append({
                        'Key': key,
                        'VersionId': marker['VersionId']
                    })

        count = len(versions_to_delete)
        if dry_run:
            if count > 0:
                print(f"Would purge: {key} ({count} versions/markers)")
            return count
        else:
            if count == 0:
                return 0

            # Perform batched deletion
            for i in range(0, count, BATCH_SIZE):
                batch = versions_to_delete[i:i + BATCH_SIZE]
                s3_client.delete_objects(
                    Bucket=bucket_name,
                    Delete={'Objects': batch, 'Quiet': True}
                )
                time.sleep(0.05)

            print(f"✓ Fully purged: {key} ({count} versions/markers)")
            return count

    except Exception as e:
        print(f"✗ Failed to process {key}: {e}")
        time.sleep(3)
        return 0


def main(args):
    config = Config(
        max_pool_connections=args.max_workers * 4,
        retries={
            'max_attempts': 15,
            'mode': 'adaptive'
        }
    )

    session = boto3.Session(
        aws_access_key_id=args.aws_access_key_id,
        aws_secret_access_key=args.aws_secret_access_key
    )
    s3_client = session.client('s3', config=config)

    mode = "DRY-RUN (no changes will be made)" if args.dry_run else "LIVE DELETE"
    print(f"Starting S3 full purge on bucket: {args.bucket}")
    print(f"Mode: {mode}")
    print(f"Workers: {args.max_workers} | Connection pool: {config.max_pool_connections} | Batch size: {BATCH_SIZE}\n")
    print("Warning: Very high worker counts (>25) can trigger S3 throttling.\n")

    # Phase 1: Discover keys + gather bucket statistics
    keys_to_clean = set()
    current_object_count = 0
    total_size_bytes = 0
    paginator = s3_client.get_paginator('list_object_versions')
    page_count = 0

    print("Phase 1/2 - Scanning for objects with delete markers...")
    for page in paginator.paginate(Bucket=args.bucket):
        page_count += 1

        for marker in page.get('DeleteMarkers', []):
            if marker.get('IsLatest', False):
                keys_to_clean.add(marker['Key'])

        for version in page.get('Versions', []):
            if version.get('IsLatest', False):
                current_object_count += 1
                total_size_bytes += version.get('Size', 0)

        if page_count % 50 == 0:
            print(f"  Scanned {page_count:,} pages | Found {len(keys_to_clean):,} keys to clean...")

    print(f"Phase 1 complete. Found {len(keys_to_clean):,} objects to process.")
    print(f"Bucket contains {current_object_count:,} current objects using {format_bytes(total_size_bytes)}\n")

    if not keys_to_clean:
        print("No objects with delete markers found.")
        return

    # Phase 2: Process each key
    print(f"Phase 2/2 - {'Simulating' if args.dry_run else 'Purging'} objects...")
    total_versions = 0
    completed = 0
    start_time = time.time()

    with ThreadPoolExecutor(max_workers=args.max_workers) as executor:
        future_to_key = {
            executor.submit(clean_key, s3_client, args.bucket, key, args.dry_run): key
            for key in keys_to_clean
        }

        for future in as_completed(future_to_key):
            key = future_to_key[future]
            try:
                version_count = future.result()
                total_versions += version_count
                completed += 1
            except Exception as exc:
                print(f"Unexpected error processing {key}: {exc}")
                completed += 1

            if completed % 25 == 0 or completed == len(keys_to_clean):
                elapsed = time.time() - start_time
                rate = completed / elapsed if elapsed > 0 else 0
                print(f"Progress: {completed:,}/{len(keys_to_clean):,} keys "
                      f"({rate:.1f} keys/sec) | Total versions found: {total_versions:,}")

    if args.dry_run:
        print("\n" + "="*60)
        print("DRY-RUN SUMMARY")
        print("="*60)
        print(f"Would have purged {len(keys_to_clean):,} objects")
        print(f"Would have deleted approximately {total_versions:,} versions/markers")
        print(f"Bucket contains {current_object_count:,} current objects using {format_bytes(total_size_bytes)}")
        print("No changes were made to the bucket.")
    else:
        print("\n✓ Live purge completed successfully!")
        print(f"Bucket contained {current_object_count:,} current objects using {format_bytes(total_size_bytes)}")

    print(f"Total time: {time.time() - start_time:.1f} seconds")


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description="S3 full purge - removes ALL versions for objects with delete markers")
    parser.add_argument('--aws_access_key_id', required=True)
    parser.add_argument('--aws_secret_access_key', required=True)
    parser.add_argument('--bucket', required=True, help='S3 bucket name')
    parser.add_argument('--dry-run', action='store_true', help='Show what would be deleted without making any changes')
    parser.add_argument('--max-workers', type=int, default=20, help='Number of concurrent workers (recommended 10-25)')
    args = parser.parse_args()

    if args.max_workers < 1:
        print("Error: --max-workers must be at least 1")
        sys.exit(1)

    main(args)
