"""The file a run works on, staged in the DataOps bucket, and how the tasks of a run reach it.

`download_dataset_edc` leaves the transferred distribution in the DataOps bucket. It used to read the whole file back
and return it as the task's result, so every later task received it through Airflow's metadata database (an XCom). That
holds for a file of a few megabytes and fails for one of 100 MB or more: the string is held in memory several times and
written to a database row. The task now returns a reference, `{"bucket": ..., "key": ...}`, and each task that needs
the file reads it from the bucket itself (`content_of`), or copies it straight to a file (`copy_to_path`) when all it
does is hand it to the pipeline, which reads files.
"""
from __future__ import annotations

from pathlib import Path

from airflow.providers.amazon.aws.hooks.s3 import S3Hook

from dali.utils import DATAOPS_S3_CONN_ID


def file_ref(bucket: str, key: str) -> dict:
    """The reference one task hands to the next in place of a file's content."""
    return {"bucket": bucket, "key": key}


def need_title(asset_title: str | None) -> str:
    """The tasks that take a file by content or by reference keep their original positional order, file first, so
    `asset_title` has a default only to let the file be left out; it is still required."""
    if not asset_title:
        raise TypeError("asset_title is required")
    return asset_title


def _check(ref: dict) -> tuple[str, str]:
    if not isinstance(ref, dict) or not ref.get("bucket") or not ref.get("key"):
        raise ValueError(f"[staging] not a file reference (needs bucket and key): {ref!r}")
    return ref["bucket"], ref["key"]


def read_staged_content(ref: dict) -> str:
    """The text of the staged file."""
    bucket, key = _check(ref)
    obj = S3Hook(aws_conn_id=DATAOPS_S3_CONN_ID).get_key(key=key, bucket_name=bucket)
    return obj.get()["Body"].read().decode("utf-8")


def content_of(file_content: str | None, ref: dict | None) -> str:
    """The file's text from whichever of the two a task was given: the content itself (small files, tests, callers that
    still pass it) or the reference to the staged file. Exactly one is expected; the content wins if both are given."""
    if file_content is not None:
        return file_content
    if ref is None:
        raise ValueError("[staging] a task needs either file_content or file_ref")
    return read_staged_content(ref)


def copy_to_path(file_content: str | None, ref: dict | None, path: Path) -> int:
    """Put the file at `path` and return its size in bytes. A staged file is streamed from the bucket in parts, so the
    worker never holds more of it than one part."""
    path = Path(path)
    if file_content is not None:
        path.write_text(file_content, encoding="utf-8")
        return path.stat().st_size
    if ref is None:
        raise ValueError("[staging] a task needs either file_content or file_ref")
    bucket, key = _check(ref)
    obj = S3Hook(aws_conn_id=DATAOPS_S3_CONN_ID).get_key(key=key, bucket_name=bucket)
    with path.open("wb") as out:
        obj.download_fileobj(out)
    return path.stat().st_size
