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
Delete all versions of S3 objects whose latest entry is a delete marker. Versions are discovered in one bucket scan and deleted in batches of up to 1,000, with concurrent requests controlled by `--max-workers`. Use `--dry-run` to preview the objects and version counts without deleting anything.
```
s3_full_delete.py --aws_access_key_id AWS_ACCESS_KEY_ID
                  --aws_secret_access_key AWS_SECRET_ACCESS_KEY
                  --bucket BUCKET
                  [--dry-run]
                  [--max-workers 20]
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

