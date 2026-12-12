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
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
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

def delete_batch(s3_client, bucket_name, versions):
    response = s3_client.delete_objects(
        Bucket=bucket_name,
        Delete={'Objects': versions, 'Quiet': True}
    )
    return response.get('Errors', [])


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
    versions_to_delete = []
    current_object_count = 0
    total_size_bytes = 0
    paginator = s3_client.get_paginator('list_object_versions')
    page_count = 0

    print("Phase 1/2 - Scanning for objects with delete markers...")
    for page in paginator.paginate(Bucket=args.bucket):
        page_count += 1

        # Identify marked keys before collecting this page's versions.
        for marker in page.get('DeleteMarkers', []):
            if marker.get('IsLatest', False):
                keys_to_clean.add(marker['Key'])

        for version in page.get('Versions', []):
            if version.get('IsLatest', False):
                current_object_count += 1
                total_size_bytes += version.get('Size', 0)
            if version['Key'] in keys_to_clean:
                versions_to_delete.append({
                    'Key': version['Key'],
                    'VersionId': version['VersionId']
                })

        for marker in page.get('DeleteMarkers', []):
            if marker['Key'] in keys_to_clean:
                versions_to_delete.append({
                    'Key': marker['Key'],
                    'VersionId': marker['VersionId']
                })

        if page_count % 50 == 0:
            print(f"  Scanned {page_count:,} pages | Found {len(keys_to_clean):,} keys to clean...")

    print(f"Phase 1 complete. Found {len(keys_to_clean):,} objects to process.")
    print(f"Bucket contains {current_object_count:,} current objects using {format_bytes(total_size_bytes)}\n")

    if not keys_to_clean:
        print("No objects with delete markers found.")
        return

    # Phase 2: Preview or batch-delete collected versions
    print(f"Phase 2/2 - {'Simulating' if args.dry_run else 'Purging'} objects...")
    total_versions = len(versions_to_delete)
    start_time = time.time()

    if args.dry_run:
        for key, count in sorted(Counter(item['Key'] for item in versions_to_delete).items()):
            print(f"Would purge: {key} ({count} versions/markers)")

        print("\n" + "="*60)
        print("DRY-RUN SUMMARY")
        print("="*60)
        print(f"Would have purged {len(keys_to_clean):,} objects")
        print(f"Would have deleted approximately {total_versions:,} versions/markers")
        print(f"Bucket contains {current_object_count:,} current objects using {format_bytes(total_size_bytes)}")
        print("No changes were made to the bucket.")
    else:
        batches = (
            versions_to_delete[index:index + BATCH_SIZE]
            for index in range(0, total_versions, BATCH_SIZE)
        )
        total_batches = (total_versions + BATCH_SIZE - 1) // BATCH_SIZE
        pending = {}
        completed_batches = 0
        deleted_versions = 0
        failed_versions = 0

        with ThreadPoolExecutor(max_workers=args.max_workers) as executor:
            batch_iterator = iter(batches)

            def submit_next_batch():
                try:
                    batch = next(batch_iterator)
                except StopIteration:
                    return False
                future = executor.submit(delete_batch, s3_client, args.bucket, batch)
                pending[future] = batch
                return True

            for _ in range(min(args.max_workers, total_batches)):
                submit_next_batch()

            while pending:
                completed, _ = wait(pending, return_when=FIRST_COMPLETED)
                for future in completed:
                    batch = pending.pop(future)
                    try:
                        errors = future.result()
                        failed_versions += len(errors)
                        deleted_versions += len(batch) - len(errors)
                        for error in errors:
                            print(
                                f"Delete failed for {error.get('Key')} "
                                f"(version {error.get('VersionId')}): "
                                f"{error.get('Code')}: {error.get('Message')}"
                            )
                    except Exception as exc:
                        failed_versions += len(batch)
                        print(f"Delete request failed for {len(batch)} versions/markers: {exc}")

                    completed_batches += 1
                    elapsed = time.time() - start_time
                    rate = completed_batches / elapsed if elapsed > 0 else 0
                    print(f"Progress: {completed_batches:,}/{total_batches:,} batches "
                          f"({rate:.1f} batches/sec) | Deleted: {deleted_versions:,} "
                          f"| Failed: {failed_versions:,}")
                    submit_next_batch()

        if failed_versions:
            print(f"\nLive purge completed with errors: {deleted_versions:,} deleted; "
                  f"{failed_versions:,} failed.")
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
