import io
import unittest
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import patch

from src import s3_full_delete


class FakePaginator:
    def __init__(self, pages):
        self.pages = pages
        self.paginate_calls = 0

    def paginate(self, **kwargs):
        self.paginate_calls += 1
        return iter(self.pages)


class FakeS3Client:
    def __init__(self, pages, delete_handler=None):
        self.paginator = FakePaginator(pages)
        self.delete_handler = delete_handler
        self.delete_calls = []

    def get_paginator(self, operation_name):
        self.operation_name = operation_name
        return self.paginator

    def delete_objects(self, **kwargs):
        self.delete_calls.append(kwargs)
        if self.delete_handler:
            return self.delete_handler(kwargs)
        return {"Deleted": kwargs["Delete"]["Objects"]}


def run_main(client, dry_run=False, max_workers=4):
    session = SimpleNamespace(client=lambda service, config: client)
    args = SimpleNamespace(
        aws_access_key_id="key",
        aws_secret_access_key="secret",
        bucket="bucket",
        dry_run=dry_run,
        max_workers=max_workers,
    )
    output = io.StringIO()
    with patch.object(s3_full_delete.boto3, "Session", return_value=session):
        with redirect_stdout(output):
            s3_full_delete.main(args)
    return output.getvalue()


def version(key, version_id, is_latest=False, size=0):
    return {
        "Key": key,
        "VersionId": version_id,
        "IsLatest": is_latest,
        "Size": size,
    }


def marker(key, version_id, is_latest=False):
    return {"Key": key, "VersionId": version_id, "IsLatest": is_latest}


class S3FullDeleteTests(unittest.TestCase):
    def test_discovers_once_and_deletes_all_versions_for_marked_keys_only(self):
        client = FakeS3Client([
            {
                "Versions": [
                    version("marked", "v1"),
                    version("live", "live-v1", is_latest=True, size=25),
                    version("marked-suffix", "suffix-v1"),
                ],
                "DeleteMarkers": [
                    marker("marked", "marker-old"),
                    marker("marked", "marker-latest", is_latest=True),
                ],
            },
            {
                "Versions": [version("marked", "v2")],
                "DeleteMarkers": [marker("marked-suffix", "suffix-marker")],
            },
        ])

        output = run_main(client)

        self.assertEqual(client.paginator.paginate_calls, 1)
        self.assertEqual(len(client.delete_calls), 1)
        objects = client.delete_calls[0]["Delete"]["Objects"]
        self.assertEqual(
            {(item["Key"], item["VersionId"]) for item in objects},
            {
                ("marked", "v1"),
                ("marked", "marker-old"),
                ("marked", "marker-latest"),
                ("marked", "v2"),
            },
        )
        self.assertNotIn("live", {item["Key"] for item in objects})
        self.assertNotIn("marked-suffix", {item["Key"] for item in objects})
        self.assertIn("4", output)

    def test_dry_run_counts_targets_without_deleting(self):
        client = FakeS3Client([{
            "Versions": [version("marked", "v1")],
            "DeleteMarkers": [marker("marked", "marker", is_latest=True)],
        }])

        output = run_main(client, dry_run=True)

        self.assertEqual(client.paginator.paginate_calls, 1)
        self.assertEqual(client.delete_calls, [])
        self.assertIn("Would have deleted approximately 2 versions/markers", output)

    def test_no_marked_keys_sends_no_delete_requests(self):
        client = FakeS3Client([{
            "Versions": [version("live", "v1", is_latest=True, size=10)],
            "DeleteMarkers": [marker("historical", "old-marker")],
        }])

        output = run_main(client)

        self.assertEqual(client.paginator.paginate_calls, 1)
        self.assertEqual(client.delete_calls, [])
        self.assertIn("No objects with delete markers found", output)

    def test_many_small_keys_use_minimum_number_of_delete_batches(self):
        key_count = 2301
        client = FakeS3Client([{
            "Versions": [],
            "DeleteMarkers": [
                marker(f"key-{index:04d}", f"marker-{index}", is_latest=True)
                for index in range(key_count)
            ],
        }])

        run_main(client, max_workers=20)

        self.assertEqual(client.paginator.paginate_calls, 1)
        self.assertEqual(len(client.delete_calls), 3)
        self.assertEqual(
            [len(call["Delete"]["Objects"]) for call in client.delete_calls],
            [1000, 1000, 301],
        )

    def test_partial_delete_errors_are_reported(self):
        client = FakeS3Client(
            [{
                "Versions": [],
                "DeleteMarkers": [marker("marked", "marker", is_latest=True)],
            }],
            delete_handler=lambda kwargs: {
                "Errors": [{
                    "Key": "marked",
                    "VersionId": "marker",
                    "Code": "AccessDenied",
                    "Message": "denied",
                }]
            },
        )

        output = run_main(client)

        self.assertIn("AccessDenied", output)
        self.assertIn("1 failed", output)

    def test_failed_delete_request_is_reported_without_stopping_other_batches(self):
        def fail_first_batch(kwargs):
            if kwargs["Delete"]["Objects"][0]["Key"] == "key-0000":
                raise RuntimeError("request failed")
            return {"Deleted": kwargs["Delete"]["Objects"]}

        client = FakeS3Client([{
            "Versions": [],
            "DeleteMarkers": [
                marker(f"key-{index:04d}", f"marker-{index}", is_latest=True)
                for index in range(1001)
            ],
        }], delete_handler=fail_first_batch)

        output = run_main(client, max_workers=2)

        self.assertEqual(len(client.delete_calls), 2)
        self.assertIn("request failed", output)
        self.assertIn("1,000 failed", output)


if __name__ == "__main__":
    unittest.main()