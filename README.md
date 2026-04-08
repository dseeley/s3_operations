# s3 operations
Consists of a number of s3 utils

## restore_from_glacier.py
Restore all S3 objects from Glacier.  Threaded for speed.  Will omit objects that are already temporarily restored, and that have restore in progress.
```
restore_from_glacier.py --aws_access_key_id AWS_ACCESS_KEY_ID
                        --aws_secret_access_key AWS_SECRET_ACCESS_KEY
                        --bucket BUCKET
```

## s3_full_delete.py
Delete all versions of S3 objects in a bucket that are marked for deletion.
```
restore_from_glacier.py --aws_access_key_id AWS_ACCESS_KEY_ID
                        --aws_secret_access_key AWS_SECRET_ACCESS_KEY
                        --bucket BUCKET
                        --dry_run
                        --max-workers
```

## s3_undelete.py
Remove delete markers from S3 objects in a bucket. 
```
s3_undelete.py --aws_access_key_id AWS_ACCESS_KEY_ID
               --aws_secret_access_key AWS_SECRET_ACCESS_KEY
               --bucket BUCKET
```

## Requirements
+ boto3

