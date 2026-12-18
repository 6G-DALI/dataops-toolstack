"""
Tests for dali.staging — how the tasks of a run reach the file download_dataset_edc left in the DataOps bucket — and for the
tasks that take it by reference. Run from the airflow directory:

    PYTHONPATH=plugins pytest tests/test_staging.py -v
"""
import io
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from dali.staging import content_of, copy_to_path, file_ref, read_staged_content

REF = file_ref("6g-dali-dataops", "abc.csv")
CSV = "a,b\n1,2\n3,4\n"


def _hook(body: bytes):
    hook = MagicMock()
    obj = hook.get_key.return_value
    obj.get.return_value = {"Body": io.BytesIO(body)}
    obj.download_fileobj.side_effect = lambda out: out.write(body)
    return hook


def test_file_ref_is_plain_json_data():
    assert REF == {"bucket": "6g-dali-dataops", "key": "abc.csv"}


@patch("dali.staging.S3Hook")
def test_read_staged_content_reads_that_object(hook_cls):
    hook_cls.return_value = _hook(CSV.encode())
    assert read_staged_content(REF) == CSV
    hook_cls.return_value.get_key.assert_called_once_with(key="abc.csv", bucket_name="6g-dali-dataops")


@patch("dali.staging.S3Hook")
def test_content_wins_over_a_reference_and_is_not_fetched(hook_cls):
    assert content_of("given", REF) == "given"
    hook_cls.assert_not_called()


@patch("dali.staging.S3Hook")
def test_content_of_uses_the_reference_when_there_is_no_content(hook_cls):
    hook_cls.return_value = _hook(CSV.encode())
    assert content_of(None, REF) == CSV


def test_content_of_needs_one_of_the_two():
    with pytest.raises(ValueError, match="file_content or file_ref"):
        content_of(None, None)


@pytest.mark.parametrize("bad", [{}, {"bucket": "b"}, {"key": "k"}, "abc.csv", {"bucket": "", "key": "k"}])
def test_a_malformed_reference_is_refused(bad):
    with pytest.raises(ValueError, match="not a file reference"):
        read_staged_content(bad)


@patch("dali.staging.S3Hook")
def test_copy_to_path_streams_a_staged_file(hook_cls, tmp_path: Path):
    hook_cls.return_value = _hook(CSV.encode())
    target = tmp_path / "in.csv"
    assert copy_to_path(None, REF, target) == len(CSV)
    assert target.read_bytes() == CSV.encode()
    # Streamed in parts, not read whole into memory.
    hook_cls.return_value.get_key.return_value.get.assert_not_called()


@patch("dali.staging.S3Hook")
def test_copy_to_path_writes_given_content(hook_cls, tmp_path: Path):
    target = tmp_path / "in.csv"
    size = copy_to_path(CSV, None, target)
    assert size == target.stat().st_size
    assert target.read_text(encoding="utf-8") == CSV
    hook_cls.assert_not_called()


# ── the format check takes a reference too ───────────────────────────────────

@patch("dali.staging.S3Hook")
def test_validate_file_format_reads_a_referenced_file(hook_cls):
    from dali.validation import validate_file_format
    hook_cls.return_value = _hook(CSV.encode())
    result = validate_file_format.function(asset_title="data.csv", file_ref=REF)
    assert result["success"] is True


@patch("dali.staging.S3Hook")
def test_validate_file_format_still_reports_a_malformed_referenced_file(hook_cls):
    from dali.validation import validate_file_format
    hook_cls.return_value = _hook(b'a,b\n1,"unterminated\n')
    assert validate_file_format.function(asset_title="data.csv", file_ref=REF)["success"] is False


@patch("dali.staging.S3Hook")
def test_a_file_that_cannot_be_fetched_fails_the_task_instead_of_the_format_check(hook_cls):
    from dali.validation import validate_file_format
    hook_cls.return_value.get_key.side_effect = RuntimeError("bucket unreachable")
    with pytest.raises(RuntimeError, match="bucket unreachable"):
        validate_file_format.function(asset_title="data.csv", file_ref=REF)


def test_the_tasks_still_require_a_title():
    from dali.validation import validate_file_format
    with pytest.raises(TypeError, match="asset_title"):
        validate_file_format.function(file_content=CSV)
