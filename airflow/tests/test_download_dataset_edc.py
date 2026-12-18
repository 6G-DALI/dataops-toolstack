"""
Tests for download_dataset_edc — runs without a live Airflow or EDC deployment.

Run with:
    cd airflow
    PYTHONPATH=plugins pytest tests/test_download_dataset_edc.py -v
"""

from __future__ import annotations

import io
from unittest.mock import MagicMock, call, patch

import pytest

# ── Params used across all tests ─────────────────────────────────────────────

PARAMS = {
    "dataset_id":       "6g-dali-staging-eur-experiment-1",
    "asset_id":         "ab7f9ca6-4f16-463b-8d0a-d246c4314e31",
    "catalogue_id":     "6g-dali-staging-eur",
}

PRESIGNED_PUT_URL = "https://dataops-minio/6g-dali-dataops/9f1c.csv?X-Amz-Signature=abc123"
CSV_CONTENT       = "timestamp,value\n2025-01-01,42\n2025-01-02,99\n"
ASSET_ID          = PARAMS["asset_id"]
# Set by dataops-orchestrator from the uploaded file's own name
# (edc_client.register_asset); what asset_title is resolved from.
ASSET_NAME        = "part-00000.csv"
# The staging bucket download_dataset_edc pulls into — fixed in code, not a param.
STAGING_BUCKET    = "6g-dali-dataops"


# ── EDC API response fixtures ─────────────────────────────────────────────────

def _catalog_response(**props):
    """A catalogue entry for the asset. `props` overrides the asset properties
    asset_title is resolved from (name, contenttype)."""
    entry = {
        "@id": ASSET_ID,
        "name": ASSET_NAME,
    }
    entry.update(props)
    entry["odrl:hasPolicy"] = [{
        "@id":              "offer-001",
        "@type":            "odrl:Offer",
        "odrl:permission":  [],
        "odrl:prohibition": [],
        "odrl:obligation":  [],
    }]
    return {"dcat:dataset": [entry]}

def _negotiation_started():  return {"@id": "neg-001"}
def _negotiation_finalized(): return {"edc:state": "FINALIZED", "edc:contractAgreementId": "agr-001"}
def _transfer_started():     return {"@id": "xfer-001"}
def _transfer_completed():   return {"edc:state": "COMPLETED"}


# ── Helpers ───────────────────────────────────────────────────────────────────

def _mock_response(json_data, status=200):
    m = MagicMock()
    m.status_code = status
    m.json.return_value = json_data
    m.raise_for_status = MagicMock()
    return m


# ── Tests ─────────────────────────────────────────────────────────────────────

@patch("dali.datalake.get_current_context", return_value={"params": PARAMS})
@patch("dali.datalake.S3Hook")
@patch("dali.datalake.requests")
def test_happy_path(mock_requests, mock_s3hook_cls, _mock_ctx):
    """Full successful flow — contract negotiated, file transferred, content returned."""

    # EDC API responses
    mock_requests.post.side_effect = [
        _mock_response(_catalog_response()),      # catalog/request
        _mock_response(_negotiation_started()),   # contractnegotiations
        _mock_response(_transfer_started()),      # transferprocesses
    ]
    mock_requests.get.side_effect = [
        _mock_response(_negotiation_finalized()), # poll negotiation
        _mock_response(_transfer_completed()),    # poll transfer
    ]

    # S3 mock
    mock_hook = MagicMock()
    mock_s3hook_cls.return_value = mock_hook
    mock_hook.get_conn.return_value.generate_presigned_url.return_value = PRESIGNED_PUT_URL
    mock_hook.get_key.return_value.get.return_value = {
        "Body": io.BytesIO(CSV_CONTENT.encode())
    }

    from dali.datalake import download_dataset_edc
    result = download_dataset_edc.function()

    # A reference to the staged file, never its content: a 100 MB file does not survive Airflow's metadata database.
    assert set(result) == {"file_ref", "asset_title"}
    assert result["asset_title"] == ASSET_NAME
    assert result["file_ref"]["bucket"] == "6g-dali-dataops"
    assert result["file_ref"]["key"].endswith(".csv")
    mock_hook.get_key.assert_called_once_with(key=result["file_ref"]["key"], bucket_name="6g-dali-dataops")
    # The file itself was not read in this task.
    mock_hook.get_key.return_value.get.assert_not_called()

    # The catalogue is filtered by the asset's @id — the identifier
    # dataops-orchestrator registers it under (edc_client.register_asset).
    catalog_call = mock_requests.post.call_args_list[0]
    query = (catalog_call.kwargs.get("json") or catalog_call.args[1])["querySpec"]
    assert query["filterExpression"][0]["operandRight"] == ASSET_ID

    # Presigned URL generated against the staging bucket, under the asset's
    # own extension.
    presign = mock_hook.get_conn.return_value.generate_presigned_url
    presign.assert_called_once()
    assert presign.call_args.kwargs["Params"]["Bucket"] == STAGING_BUCKET
    staged_key = presign.call_args.kwargs["Params"]["Key"]
    assert staged_key.endswith(".csv")
    assert presign.call_args.kwargs["ExpiresIn"] == pytest.approx(240, abs=10)

    # Transfer initiated with presigned URL as destination
    transfer_call = mock_requests.post.call_args_list[2]
    body = transfer_call.kwargs.get("json") or transfer_call.args[1]
    assert body["assetId"]                    == ASSET_ID
    assert body["dataDestination"]["type"]    == "PresignedHttpData"
    assert body["dataDestination"]["baseUrl"] == PRESIGNED_PUT_URL
    assert body["dataDestination"]["method"]  == "PUT"

    # File read back from the staging bucket, at the key we staged it under
    mock_hook.get_key.assert_called_once_with(
        key=staged_key, bucket_name=STAGING_BUCKET
    )


def _run_ok(mock_requests, mock_s3hook_cls, catalog):
    """Drive a full successful flow against `catalog` and return the result."""
    mock_requests.post.side_effect = [
        _mock_response(catalog),
        _mock_response(_negotiation_started()),
        _mock_response(_transfer_started()),
    ]
    mock_requests.get.side_effect = [
        _mock_response(_negotiation_finalized()),
        _mock_response(_transfer_completed()),
    ]
    mock_hook = MagicMock()
    mock_s3hook_cls.return_value = mock_hook
    mock_hook.get_conn.return_value.generate_presigned_url.return_value = PRESIGNED_PUT_URL
    mock_hook.get_key.return_value.get.return_value = {"Body": io.BytesIO(CSV_CONTENT.encode())}

    from dali.datalake import download_dataset_edc
    return download_dataset_edc.function()


@patch("dali.datalake.get_current_context", return_value={"params": PARAMS})
@patch("dali.datalake.S3Hook")
@patch("dali.datalake.requests")
def test_asset_title_from_contenttype(mock_requests, mock_s3hook_cls, _mock_ctx):
    """With no usable name property, the extension comes from contenttype —
    so a JSON Lines distribution isn't handed to the CSV parser."""
    catalog = _catalog_response(name="", contenttype="application/jsonl")
    result = _run_ok(mock_requests, mock_s3hook_cls, catalog)
    assert result["asset_title"] == f"{ASSET_ID}.jsonl"


@patch("dali.datalake.get_current_context", return_value={"params": PARAMS})
@patch("dali.datalake.S3Hook")
@patch("dali.datalake.requests")
def test_asset_title_prefixed_property_keys(mock_requests, mock_s3hook_cls, _mock_ctx):
    """EDC may return properties bare, prefixed or as full IRIs depending on
    how the response was compacted — all three have to resolve."""
    catalog = _catalog_response()
    entry = catalog["dcat:dataset"][0]
    del entry["name"]
    entry["https://w3id.org/edc/v0.0.1/ns/name"] = {"@value": "counters.tsv"}
    result = _run_ok(mock_requests, mock_s3hook_cls, catalog)
    assert result["asset_title"] == "counters.tsv"


@patch("dali.datalake.get_current_context", return_value={"params": PARAMS})
@patch("dali.datalake.S3Hook")
@patch("dali.datalake.requests")
def test_asset_title_falls_back_to_csv(mock_requests, mock_s3hook_cls, _mock_ctx):
    """Neither a usable name nor a known contenttype — default to .csv."""
    catalog = _catalog_response(name="", contenttype="application/octet-stream")
    result = _run_ok(mock_requests, mock_s3hook_cls, catalog)
    assert result["asset_title"] == f"{ASSET_ID}.csv"


@patch("dali.datalake.get_current_context", return_value={"params": PARAMS})
@patch("dali.datalake.S3Hook")
@patch("dali.datalake.requests")
def test_asset_not_found_raises(mock_requests, mock_s3hook_cls, _mock_ctx):
    """Raises RuntimeError when the provider catalogue does not contain the asset."""
    mock_requests.post.return_value = _mock_response({"dcat:dataset": []})

    from dali.datalake import download_dataset_edc
    with pytest.raises(RuntimeError, match="not found in provider catalogue"):
        download_dataset_edc.function()


@patch("dali.datalake.get_current_context", return_value={"params": PARAMS})
@patch("dali.datalake.S3Hook")
@patch("dali.datalake.requests")
def test_negotiation_terminated_raises(mock_requests, mock_s3hook_cls, _mock_ctx):
    """Raises RuntimeError when the contract negotiation is TERMINATED."""
    mock_requests.post.side_effect = [
        _mock_response(_catalog_response()),
        _mock_response(_negotiation_started()),
    ]
    mock_requests.get.return_value = _mock_response({"edc:state": "TERMINATED"})

    from dali.datalake import download_dataset_edc
    with pytest.raises(RuntimeError, match="negotiation failed"):
        download_dataset_edc.function()


@patch("dali.datalake.get_current_context", return_value={"params": PARAMS})
@patch("dali.datalake.S3Hook")
@patch("dali.datalake.requests")
@patch("dali.datalake.EDC_POLL_TIMEOUT", 0)
def test_negotiation_timeout_raises(mock_requests, mock_s3hook_cls, _mock_ctx):
    """Raises TimeoutError when negotiation does not complete in time."""
    mock_requests.post.side_effect = [
        _mock_response(_catalog_response()),
        _mock_response(_negotiation_started()),
    ]
    mock_requests.get.return_value = _mock_response({"edc:state": "REQUESTED"})

    from dali.datalake import download_dataset_edc
    with pytest.raises(TimeoutError, match="negotiation did not complete"):
        download_dataset_edc.function()


@patch("dali.datalake.get_current_context", return_value={"params": PARAMS})
@patch("dali.datalake.S3Hook")
@patch("dali.datalake.requests")
def test_transfer_terminated_raises(mock_requests, mock_s3hook_cls, _mock_ctx):
    """Raises RuntimeError when the data transfer is TERMINATED."""
    mock_requests.post.side_effect = [
        _mock_response(_catalog_response()),
        _mock_response(_negotiation_started()),
        _mock_response(_transfer_started()),
    ]
    mock_requests.get.side_effect = [
        _mock_response(_negotiation_finalized()),
        _mock_response({"edc:state": "TERMINATED"}),
    ]

    mock_hook = MagicMock()
    mock_s3hook_cls.return_value = mock_hook
    mock_hook.get_conn.return_value.generate_presigned_url.return_value = PRESIGNED_PUT_URL

    from dali.datalake import download_dataset_edc
    with pytest.raises(RuntimeError, match="transfer failed"):
        download_dataset_edc.function()