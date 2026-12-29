"""Unit tests for src/pgfanout/storage.py.

No live Postgres or S3 needed — the local backend is exercised end-to-end
against a tmp_path fixture, and the S3 backend is driven by a botocore
Stubber (pure in-process client stub that records expected requests and
returns canned responses).
"""

import io
import os
import signal
import threading
import time

import boto3
import pytest
from botocore.exceptions import ClientError
from botocore.stub import Stubber

from pgfanout import storage
from pgfanout.storage import (
    Blob,
    LocalBlob,
    S3Blob,
    _is_not_found,
    is_dir,
    is_file,
    is_s3_uri,
    list_dir,
    localize,
    make_blob,
    make_s3_client,
    makedirs,
    parse_s3_uri,
)
from pgfanout.storage import (
    join as storage_join,
)


def test_local_blob_write_read_roundtrip(tmp_path):
    path = tmp_path / "part1.bin"
    blob = LocalBlob(str(path))

    payload = b"\x01\x02\x03" + b"Z" * 1024 + b"\xff\xff"
    with blob.open_write() as f:
        f.write(payload)

    assert blob.exists()
    assert blob.size() == len(payload)

    with blob.open_read() as f:
        assert f.read() == payload


def test_local_blob_creates_parent_dirs(tmp_path):
    """open_write must mkdir-p intermediate directories."""
    nested = tmp_path / "a" / "b" / "c" / "part.bin"
    blob = LocalBlob(str(nested))
    with blob.open_write() as f:
        f.write(b"hello")
    assert os.path.isfile(str(nested))
    assert blob.size() == 5


def test_size_on_missing_blob_is_zero(tmp_path):
    blob = LocalBlob(str(tmp_path / "missing.bin"))
    assert blob.size() == 0
    assert not blob.exists()


def test_delete_is_idempotent(tmp_path):
    path = tmp_path / "gone.bin"
    path.write_bytes(b"x")
    blob = LocalBlob(str(path))
    blob.delete()
    assert not blob.exists()
    # Deleting again must not raise.
    blob.delete()


def test_uri_returns_path_for_local(tmp_path):
    blob = LocalBlob(str(tmp_path / "p.bin"))
    assert blob.uri == str(tmp_path / "p.bin")


def test_make_blob_returns_local_for_plain_path(tmp_path):
    blob = make_blob(str(tmp_path / "x.bin"))
    assert isinstance(blob, LocalBlob)
    assert isinstance(blob, Blob)


def test_local_blob_overwrite(tmp_path):
    """open_write must truncate an existing blob (matches previous behaviour)."""
    path = tmp_path / "part.bin"
    blob = LocalBlob(str(path))

    with blob.open_write() as f:
        f.write(b"old_content_is_longer")
    with blob.open_write() as f:
        f.write(b"new")

    assert blob.size() == 3
    with blob.open_read() as f:
        assert f.read() == b"new"


# ---------------------------------------------------------------------------
# parse_s3_uri
# ---------------------------------------------------------------------------


def test_parse_s3_uri_basic():
    assert parse_s3_uri("s3://mybucket/some/key.bin") == (
        "mybucket",
        "some/key.bin",
    )


def test_parse_s3_uri_deep_key():
    assert parse_s3_uri("s3://b/a/b/c/d/file") == ("b", "a/b/c/d/file")


@pytest.mark.parametrize(
    "bad_uri",
    [
        "s3://bucket",  # no key
        "s3://bucket/",  # empty key
        "s3:///key",  # no bucket
        "http://bucket/key",  # wrong scheme
        "bucket/key",  # no scheme
    ],
)
def test_parse_s3_uri_rejects_malformed(bad_uri):
    with pytest.raises(ValueError):
        parse_s3_uri(bad_uri)


# ---------------------------------------------------------------------------
# S3Blob: helpers
# ---------------------------------------------------------------------------


def _stub_client():
    """Return (stubbed_client, stubber) both activated and ready to use.

    Uses botocore's Stubber so these unit tests stay in-process (no moto
    server).  The returned client looks exactly like a real boto3
    client to code under test, but every API call is intercepted and
    compared against a pre-programmed list of expected requests.
    """
    client = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="AKIATEST",
        aws_secret_access_key="secret",
    )
    stubber = Stubber(client)
    stubber.activate()
    return client, stubber


# ---------------------------------------------------------------------------
# S3Blob: read / HEAD / delete paths
# ---------------------------------------------------------------------------


def test_s3_blob_size_returns_content_length():
    client, stub = _stub_client()
    stub.add_response(
        "head_object",
        {"ContentLength": 12345, "ETag": '"abc"'},
        expected_params={"Bucket": "b", "Key": "k"},
    )
    blob = S3Blob("b", "k", client=client)
    assert blob.size() == 12345
    stub.assert_no_pending_responses()


def test_s3_blob_size_returns_zero_on_404():
    client, stub = _stub_client()
    stub.add_client_error(
        "head_object",
        service_error_code="404",
        http_status_code=404,
        expected_params={"Bucket": "b", "Key": "missing"},
    )
    blob = S3Blob("b", "missing", client=client)
    assert blob.size() == 0


def test_s3_blob_exists_true_and_false():
    client, stub = _stub_client()
    stub.add_response(
        "head_object",
        {"ContentLength": 1, "ETag": '"x"'},
        expected_params={"Bucket": "b", "Key": "present"},
    )
    stub.add_client_error(
        "head_object",
        service_error_code="404",
        http_status_code=404,
        expected_params={"Bucket": "b", "Key": "missing"},
    )
    assert S3Blob("b", "present", client=client).exists() is True
    assert S3Blob("b", "missing", client=client).exists() is False


@pytest.mark.parametrize(
    ("method", "operation"),
    [("size", "head_object"), ("exists", "head_object"), ("delete", "delete_object")],
)
def test_s3_blob_propagates_missing_bucket(method, operation):
    client, stub = _stub_client()
    stub.add_client_error(
        operation,
        service_error_code="NoSuchBucket",
        http_status_code=404,
        expected_params={"Bucket": "missing", "Key": "k"},
    )
    blob = S3Blob("missing", "k", client=client)
    with pytest.raises(ClientError) as exc:
        getattr(blob, method)()
    assert exc.value.response["Error"]["Code"] == "NoSuchBucket"
    stub.assert_no_pending_responses()


def test_s3_blob_size_propagates_non_404_errors():
    """A permission error must NOT be silently swallowed as size==0."""
    client, stub = _stub_client()
    stub.add_client_error(
        "head_object",
        service_error_code="AccessDenied",
        http_status_code=403,
        expected_params={"Bucket": "b", "Key": "k"},
    )
    blob = S3Blob("b", "k", client=client)
    with pytest.raises(ClientError):
        blob.size()


def test_s3_blob_delete_swallows_not_found():
    client, stub = _stub_client()
    stub.add_client_error(
        "delete_object",
        service_error_code="NoSuchKey",
        http_status_code=404,
        expected_params={"Bucket": "b", "Key": "gone"},
    )
    # Must not raise.
    S3Blob("b", "gone", client=client).delete()


def test_s3_blob_delete_success():
    client, stub = _stub_client()
    stub.add_response(
        "delete_object",
        {},
        expected_params={"Bucket": "b", "Key": "k"},
    )
    S3Blob("b", "k", client=client).delete()
    stub.assert_no_pending_responses()


def test_s3_blob_uri_format():
    blob = S3Blob("my-bucket", "some/deep/key")
    assert blob.uri == "s3://my-bucket/some/deep/key"


def test_s3_blob_read_returns_streamed_body():
    client, stub = _stub_client()
    payload = b"\x01\x02\x03DATA\xff"
    stub.add_response(
        "get_object",
        {"Body": io.BytesIO(payload), "ContentLength": len(payload)},
        expected_params={"Bucket": "b", "Key": "k"},
    )
    blob = S3Blob("b", "k", client=client)
    with blob.open_read() as src:
        assert src.read() == payload
    stub.assert_no_pending_responses()


def test_s3_blob_read_in_chunks():
    """copy_part reads in RESTORE_CHUNK_SIZE chunks — make sure .read(n) works."""
    client, stub = _stub_client()
    payload = b"A" * 100 + b"B" * 100 + b"C" * 50
    stub.add_response(
        "get_object",
        {"Body": io.BytesIO(payload), "ContentLength": len(payload)},
        expected_params={"Bucket": "b", "Key": "k"},
    )
    blob = S3Blob("b", "k", client=client)
    collected = bytearray()
    with blob.open_read() as src:
        while True:
            chunk = src.read(64)
            if not chunk:
                break
            collected.extend(chunk)
    assert bytes(collected) == payload


# ---------------------------------------------------------------------------
# S3Blob: write / multipart paths
# ---------------------------------------------------------------------------


def _stub_multipart_upload(stub, bucket, key, parts: list[bytes], upload_id="UP1"):
    """Queue stub responses for a full multipart upload sequence."""
    stub.add_response(
        "create_multipart_upload",
        {"UploadId": upload_id, "Bucket": bucket, "Key": key},
        expected_params={"Bucket": bucket, "Key": key, "ChecksumAlgorithm": "CRC32"},
    )
    for i, body in enumerate(parts, 1):
        stub.add_response(
            "upload_part",
            {"ETag": f'"etag-{i}"'},
            expected_params={
                "Bucket": bucket,
                "Key": key,
                "PartNumber": i,
                "UploadId": upload_id,
                "Body": body,
                "ChecksumCRC32": _expected_crc32(body),
            },
        )
    stub.add_response(
        "complete_multipart_upload",
        {"Bucket": bucket, "Key": key, "ETag": '"final"'},
        expected_params={
            "Bucket": bucket,
            "Key": key,
            "UploadId": upload_id,
            "MultipartUpload": {
                "Parts": [
                    {
                        "PartNumber": i,
                        "ETag": f'"etag-{i}"',
                        "ChecksumCRC32": _expected_crc32(parts[i - 1]),
                    }
                    for i in range(1, len(parts) + 1)
                ]
            },
        },
    )


@pytest.fixture(autouse=True)
def _serial_s3_uploads(monkeypatch):
    """The Stubber-based tests queue responses in a fixed order, so upload in the
    calling thread there. The background-upload tests below pass upload_threads
    explicitly, and test_s3_upload_threads_env sets the variable itself."""
    from pgfanout import storage

    monkeypatch.setenv(storage.S3_UPLOAD_THREADS_ENV, "0")


@pytest.fixture
def tiny_part_size(monkeypatch):
    """Lower the S3 minimum part size so streaming tests can use 16 B parts.

    S3's real 5 MiB minimum would mean every streaming test allocates
    tens of MiB of memory.  The production check still exists — see
    :func:`test_s3_blob_rejects_too_small_part_size`, which doesn't use
    this fixture.
    """
    from pgfanout import storage

    monkeypatch.setattr(storage, "S3_MIN_PART_SIZE", 1)
    yield 16


def test_s3_blob_write_single_part(tiny_part_size):
    """Write smaller than part_size → one part + complete."""
    client, stub = _stub_client()
    payload = b"X" * 10
    # part_size 16 > payload 10, so one partial part flushed at close.
    _stub_multipart_upload(stub, "b", "k", [payload])

    blob = S3Blob("b", "k", client=client, part_size=tiny_part_size)
    with blob.open_write() as sink:
        sink.write(payload)
    stub.assert_no_pending_responses()


def test_s3_blob_write_multipart_splits_correctly(tiny_part_size):
    """Stream 40 bytes through 16-byte parts → 16 + 16 + 8."""
    client, stub = _stub_client()
    full = bytes(range(40))
    _stub_multipart_upload(stub, "b", "k", [full[0:16], full[16:32], full[32:40]])

    blob = S3Blob("b", "k", client=client, part_size=tiny_part_size)
    with blob.open_write() as sink:
        # Feed the buffer in small irregular writes to exercise the
        # accumulator path.
        sink.write(full[0:5])
        sink.write(full[5:25])
        sink.write(full[25:28])
        sink.write(full[28:40])
    stub.assert_no_pending_responses()


def test_s3_blob_write_exception_aborts_upload(tiny_part_size):
    """Exception inside `with` must abort the multipart, not complete it."""
    client, stub = _stub_client()
    stub.add_response(
        "create_multipart_upload",
        {"UploadId": "UP1", "Bucket": "b", "Key": "k"},
        expected_params={"Bucket": "b", "Key": "k", "ChecksumAlgorithm": "CRC32"},
    )
    stub.add_response(
        "abort_multipart_upload",
        {},
        expected_params={"Bucket": "b", "Key": "k", "UploadId": "UP1"},
    )

    blob = S3Blob("b", "k", client=client, part_size=tiny_part_size)
    with pytest.raises(RuntimeError, match="simulated failure"):
        with blob.open_write() as sink:
            sink.write(b"abc")
            raise RuntimeError("simulated failure")

    stub.assert_no_pending_responses()


def test_s3_blob_write_empty_falls_back_to_put_object(tiny_part_size):
    """Zero writes must still produce an object (via abort + PutObject)."""
    client, stub = _stub_client()
    stub.add_response(
        "create_multipart_upload",
        {"UploadId": "UP1", "Bucket": "b", "Key": "empty"},
        expected_params={"Bucket": "b", "Key": "empty", "ChecksumAlgorithm": "CRC32"},
    )
    stub.add_response(
        "abort_multipart_upload",
        {},
        expected_params={"Bucket": "b", "Key": "empty", "UploadId": "UP1"},
    )
    stub.add_response(
        "put_object",
        {"ETag": '"empty"'},
        expected_params={"Bucket": "b", "Key": "empty", "Body": b""},
    )
    blob = S3Blob("b", "empty", client=client, part_size=tiny_part_size)
    with blob.open_write():
        pass
    stub.assert_no_pending_responses()


def test_s3_blob_rejects_too_small_part_size():
    """S3 spec: parts must be >= 5 MiB.  Guard against misconfig."""
    with pytest.raises(ValueError, match=">="):
        # Construct a writer directly to bypass the _part_size override
        # trick our other tests use.
        from pgfanout.storage import _S3MultipartWriter

        _S3MultipartWriter(client=None, bucket="b", key="k", part_size=1024)


def test_s3_blob_write_abort_on_complete_failure(tiny_part_size):
    """CompleteMultipartUpload failure must abort so parts don't linger.

    Without the abort, the server retains the uploaded parts indefinitely
    (until a bucket lifecycle policy reaps them), quietly running up the
    storage bill for every failed completion.
    """
    client, stub = _stub_client()
    stub.add_response(
        "create_multipart_upload",
        {"UploadId": "UP1", "Bucket": "b", "Key": "k"},
        expected_params={"Bucket": "b", "Key": "k", "ChecksumAlgorithm": "CRC32"},
    )
    stub.add_response(
        "upload_part",
        {"ETag": '"etag-1"'},
        expected_params={
            "Bucket": "b",
            "Key": "k",
            "PartNumber": 1,
            "UploadId": "UP1",
            "Body": b"hello",
            "ChecksumCRC32": _expected_crc32(b"hello"),
        },
    )
    stub.add_client_error(
        "complete_multipart_upload",
        service_error_code="InternalError",
        service_message="boom",
    )
    stub.add_response(
        "abort_multipart_upload",
        {},
        expected_params={"Bucket": "b", "Key": "k", "UploadId": "UP1"},
    )

    blob = S3Blob("b", "k", client=client, part_size=tiny_part_size)
    with pytest.raises(ClientError):
        with blob.open_write() as sink:
            sink.write(b"hello")

    stub.assert_no_pending_responses()


def test_s3_blob_write_abort_on_keyboard_interrupt(tiny_part_size):
    """SIGINT during ``complete_multipart_upload`` must still abort.

    Regression guard for the ``except Exception`` → ``except
    BaseException`` fix.  Both ``upload_part`` and
    ``complete_multipart_upload`` are network round-trips that can
    take many seconds against a real S3 endpoint, which is exactly
    when an operator's Ctrl+C is most likely to land.  The earlier
    ``except Exception`` would skip the abort because
    ``KeyboardInterrupt`` is not a subclass of ``Exception`` — the
    multipart upload would dangle on the server until lifecycle
    policy reaped it (chargeable storage in the meantime).  Verify
    that with ``except BaseException`` the abort fires *and* the
    interrupt propagates.
    """
    client, stub = _stub_client()
    stub.add_response(
        "create_multipart_upload",
        {"UploadId": "UP1", "Bucket": "b", "Key": "k"},
        expected_params={"Bucket": "b", "Key": "k", "ChecksumAlgorithm": "CRC32"},
    )
    stub.add_response(
        "upload_part",
        {"ETag": '"etag-1"'},
        expected_params={
            "Bucket": "b",
            "Key": "k",
            "PartNumber": 1,
            "UploadId": "UP1",
            "Body": b"hello",
            "ChecksumCRC32": _expected_crc32(b"hello"),
        },
    )

    # Patch complete_multipart_upload to raise KeyboardInterrupt — the
    # canonical BaseException-but-not-Exception case.
    real_complete = client.complete_multipart_upload

    def _interrupt_complete(*_a, **_kw):
        raise KeyboardInterrupt("simulated SIGINT mid-upload")

    client.complete_multipart_upload = _interrupt_complete

    stub.add_response(
        "abort_multipart_upload",
        {},
        expected_params={"Bucket": "b", "Key": "k", "UploadId": "UP1"},
    )

    blob = S3Blob("b", "k", client=client, part_size=tiny_part_size)
    with pytest.raises(KeyboardInterrupt, match="simulated SIGINT"):
        with blob.open_write() as sink:
            sink.write(b"hello")

    # abort_multipart_upload was registered as the next stubbed response;
    # if it didn't fire (i.e. the cleanup was skipped) this assertion
    # would fail with "pending responses".
    stub.assert_no_pending_responses()
    # Restore the patched method just in case the stub's __exit__ inspects it.
    client.complete_multipart_upload = real_complete


def test_s3_blob_write_abort_on_trailing_flush_failure(tiny_part_size):
    """UploadPart failure during the final flush must also abort.

    The trailing-buffer ``_flush_part`` call runs inside ``__exit__``
    on the happy path (no exception from the ``with`` body), so a
    failure there does not hit the ``exc_type is not None`` branch.
    Must still clean up.
    """
    client, stub = _stub_client()
    stub.add_response(
        "create_multipart_upload",
        {"UploadId": "UP1", "Bucket": "b", "Key": "k"},
        expected_params={"Bucket": "b", "Key": "k", "ChecksumAlgorithm": "CRC32"},
    )
    stub.add_client_error(
        "upload_part",
        service_error_code="InternalError",
        service_message="boom",
    )
    stub.add_response(
        "abort_multipart_upload",
        {},
        expected_params={"Bucket": "b", "Key": "k", "UploadId": "UP1"},
    )

    blob = S3Blob("b", "k", client=client, part_size=tiny_part_size)
    with pytest.raises(ClientError):
        with blob.open_write() as sink:
            sink.write(b"short")  # smaller than part_size → flushed at close

    stub.assert_no_pending_responses()


# ---------------------------------------------------------------------------
# make_blob / make_s3_client
# ---------------------------------------------------------------------------


def test_make_blob_returns_s3_for_s3_uri():
    # Passing a fake client prevents make_s3_client from being invoked
    # (which would try to hit env-configured endpoints).
    client, _stub = _stub_client()
    blob = make_blob("s3://bucket/key", s3_client=client)
    assert isinstance(blob, S3Blob)
    assert blob.uri == "s3://bucket/key"


def test_make_blob_rejects_malformed_s3_uri():
    with pytest.raises(ValueError):
        make_blob("s3://bucket-no-key")


def test_make_s3_client_honours_env_endpoint(monkeypatch):
    monkeypatch.setenv("AWS_ENDPOINT_URL_S3", "https://ceph.example:7483")
    monkeypatch.setenv("AWS_REGION", "eu-west-1")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAFAKE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    client = make_s3_client()
    assert client.meta.endpoint_url == "https://ceph.example:7483"
    assert client.meta.region_name == "eu-west-1"


def test_make_s3_client_verify_false(monkeypatch):
    monkeypatch.setenv("AWS_S3_VERIFY_SSL", "false")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAFAKE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret")
    client = make_s3_client(endpoint_url="https://x")
    # botocore stores verify on the client's internal _endpoint config;
    # the public surface is client.meta.config, but verify isn't
    # exposed there.  Instead assert via a request-level test: the
    # request args dict includes verify=False.
    assert client._endpoint.http_session._verify is False


# ---------------------------------------------------------------------------
# storage.join — URI-aware path joiner
# ---------------------------------------------------------------------------


def test_join_local_matches_os_path_join(tmp_path):
    assert storage_join(str(tmp_path), "a", "b", "c") == os.path.join(str(tmp_path), "a", "b", "c")


def test_join_s3_simple():
    assert storage_join("s3://bucket/prefix", "part1.bin") == ("s3://bucket/prefix/part1.bin")


def test_join_s3_trailing_slash_on_base():
    """Trailing / on base must not produce a // in the result."""
    assert storage_join("s3://bucket/prefix/", "part1.bin") == ("s3://bucket/prefix/part1.bin")


def test_join_s3_leading_slash_on_part():
    """Leading / on a part must not override the base (unlike os.path.join)."""
    assert storage_join("s3://bucket/prefix", "/part1.bin") == ("s3://bucket/prefix/part1.bin")


def test_join_s3_multiple_parts():
    assert storage_join("s3://bucket/prefix", "schema", "table", "part1.bin") == (
        "s3://bucket/prefix/schema/table/part1.bin"
    )


def test_join_s3_no_parts_returns_normalized_base():
    assert storage_join("s3://bucket/prefix/") == "s3://bucket/prefix"


def test_join_s3_skips_empty_parts():
    assert storage_join("s3://bucket/prefix", "", "part1.bin", "") == (
        "s3://bucket/prefix/part1.bin"
    )


def test_is_not_found_recognises_shapes():
    """Tiny unit test for the error-discriminator helper."""

    class _Err(Exception):
        def __init__(self, code=None, status=None):
            self.response = {
                "Error": {"Code": code} if code else {},
                "ResponseMetadata": {"HTTPStatusCode": status} if status else {},
            }

    assert _is_not_found(_Err(code="404"))
    assert _is_not_found(_Err(code="NoSuchKey"))
    assert _is_not_found(_Err(code="NotFound"))
    assert _is_not_found(_Err(status=404))
    assert not _is_not_found(_Err(code="AccessDenied"))
    assert not _is_not_found(RuntimeError("unrelated"))


# ---------------------------------------------------------------------------
# list_dir / is_dir / is_file / makedirs — local paths
# ---------------------------------------------------------------------------


def test_list_dir_local(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b.txt").write_text("x")
    (tmp_path / "c").mkdir()
    assert list_dir(str(tmp_path)) == ["a", "b.txt", "c"]


def test_list_dir_local_missing_raises(tmp_path):
    with pytest.raises(FileNotFoundError):
        list_dir(str(tmp_path / "nope"))


def test_list_dir_local_sorted(tmp_path):
    """Contract: results must come back alphabetically sorted."""
    for name in ["zzz", "aaa", "mmm", "bbb"]:
        (tmp_path / name).touch()
    assert list_dir(str(tmp_path)) == ["aaa", "bbb", "mmm", "zzz"]


def test_is_dir_local(tmp_path):
    sub = tmp_path / "sub"
    sub.mkdir()
    assert is_dir(str(sub))
    assert not is_dir(str(tmp_path / "nope"))
    (tmp_path / "f.txt").touch()
    assert not is_dir(str(tmp_path / "f.txt"))


def test_is_file_local(tmp_path):
    f = tmp_path / "a.bin"
    f.write_bytes(b"1")
    assert is_file(str(f))
    assert not is_file(str(tmp_path / "missing.bin"))
    (tmp_path / "d").mkdir()
    assert not is_file(str(tmp_path / "d"))


def test_makedirs_local_creates_nested(tmp_path):
    target = tmp_path / "a" / "b" / "c"
    makedirs(str(target))
    assert target.is_dir()


def test_makedirs_local_is_idempotent(tmp_path):
    target = tmp_path / "d"
    makedirs(str(target))
    # Second call must not raise (exist_ok default True).
    makedirs(str(target))


# ---------------------------------------------------------------------------
# list_dir / is_dir / is_file / makedirs — S3
# ---------------------------------------------------------------------------


def test_list_dir_s3_delimited():
    """list_objects_v2 with Delimiter='/' returns both files and subdirs."""
    client, stub = _stub_client()
    stub.add_response(
        "list_objects_v2",
        {
            "IsTruncated": False,
            "KeyCount": 3,
            "Contents": [
                {"Key": "dump1/pre_data.sql"},
                {"Key": "dump1/sequences.sql"},
                # "directory marker" — key equals the request prefix; must
                # be filtered out because it's not a real child.
                {"Key": "dump1/"},
            ],
            "CommonPrefixes": [
                {"Prefix": "dump1/public/"},
                {"Prefix": "dump1/reporting/"},
            ],
        },
        expected_params={
            "Bucket": "b",
            "Prefix": "dump1/",
            "Delimiter": "/",
        },
    )
    assert list_dir("s3://b/dump1", s3_client=client) == [
        "pre_data.sql",
        "public",
        "reporting",
        "sequences.sql",
    ]


def test_list_dir_s3_trailing_slash_equivalent():
    """s3://b/pfx and s3://b/pfx/ both resolve to the same prefix listing."""
    client, stub = _stub_client()
    stub.add_response(
        "list_objects_v2",
        {"IsTruncated": False, "KeyCount": 0, "Contents": [], "CommonPrefixes": []},
        expected_params={"Bucket": "b", "Prefix": "pfx/", "Delimiter": "/"},
    )
    assert list_dir("s3://b/pfx/", s3_client=client) == []


def test_list_dir_s3_missing_returns_empty():
    """An unused S3 prefix isn't an error — listdir returns []."""
    client, stub = _stub_client()
    stub.add_response(
        "list_objects_v2",
        {"IsTruncated": False, "KeyCount": 0},
        expected_params={"Bucket": "b", "Prefix": "nope/", "Delimiter": "/"},
    )
    assert list_dir("s3://b/nope", s3_client=client) == []


def test_list_dir_s3_paginates():
    """>1000 objects must paginate transparently."""
    client, stub = _stub_client()
    # Page 1: truncated with continuation token.
    stub.add_response(
        "list_objects_v2",
        {
            "IsTruncated": True,
            "NextContinuationToken": "TOK",
            "KeyCount": 2,
            "Contents": [{"Key": "p/a"}, {"Key": "p/b"}],
            "CommonPrefixes": [{"Prefix": "p/sub1/"}],
        },
        expected_params={"Bucket": "b", "Prefix": "p/", "Delimiter": "/"},
    )
    # Page 2: final.
    stub.add_response(
        "list_objects_v2",
        {
            "IsTruncated": False,
            "KeyCount": 1,
            "Contents": [{"Key": "p/c"}],
            "CommonPrefixes": [{"Prefix": "p/sub2/"}],
        },
        expected_params={
            "Bucket": "b",
            "Prefix": "p/",
            "Delimiter": "/",
            "ContinuationToken": "TOK",
        },
    )
    assert list_dir("s3://b/p", s3_client=client) == [
        "a",
        "b",
        "c",
        "sub1",
        "sub2",
    ]


def test_is_dir_s3_true_when_content_exists():
    client, stub = _stub_client()
    stub.add_response(
        "list_objects_v2",
        {"IsTruncated": False, "KeyCount": 1, "Contents": [{"Key": "p/x"}]},
        expected_params={"Bucket": "b", "Prefix": "p/", "MaxKeys": 1},
    )
    assert is_dir("s3://b/p", s3_client=client) is True


def test_is_dir_s3_false_when_empty():
    client, stub = _stub_client()
    stub.add_response(
        "list_objects_v2",
        {"IsTruncated": False, "KeyCount": 0},
        expected_params={"Bucket": "b", "Prefix": "empty/", "MaxKeys": 1},
    )
    assert is_dir("s3://b/empty", s3_client=client) is False


def test_is_file_s3_delegates_to_head_object():
    """is_file(s3://...) is a HEAD round-trip, not a list."""
    client, stub = _stub_client()
    stub.add_response(
        "head_object",
        {"ContentLength": 42},
        expected_params={"Bucket": "b", "Key": "a/file.bin"},
    )
    stub.add_client_error(
        "head_object",
        service_error_code="404",
        http_status_code=404,
        expected_params={"Bucket": "b", "Key": "a/missing.bin"},
    )
    assert is_file("s3://b/a/file.bin", s3_client=client) is True
    assert is_file("s3://b/a/missing.bin", s3_client=client) is False


def test_makedirs_s3_is_noop():
    """makedirs on an s3 URI must NOT make an API call."""
    # Passing a None client verifies we never try to construct one —
    # the call should return immediately without touching the network.
    makedirs("s3://bucket/prefix/whatever")
    makedirs("s3://bucket")
    makedirs("s3://bucket/a/b/c/d")


# ---------------------------------------------------------------------------
# is_s3_uri helper — scheme detection
# ---------------------------------------------------------------------------


def test_is_s3_uri_recognises_s3_scheme():
    assert is_s3_uri("s3://bucket/key")
    assert is_s3_uri("s3://bucket")
    assert is_s3_uri("s3://")  # technically malformed but scheme-matches


def test_is_s3_uri_rejects_local_paths():
    assert not is_s3_uri("/tmp/backup")
    assert not is_s3_uri("./relative/path")
    assert not is_s3_uri("C:\\Windows\\tmp")
    assert not is_s3_uri("")


def test_is_s3_uri_rejects_other_schemes():
    """gs://, file://, http:// etc. must not match."""
    assert not is_s3_uri("gs://bucket/key")
    assert not is_s3_uri("file:///tmp/x")
    assert not is_s3_uri("http://example.com/x")
    # s3a and s3n are Hadoop conventions; we deliberately don't match
    # them today — if we add support later, the test documents the
    # regression surface.
    assert not is_s3_uri("s3a://bucket/key")
    assert not is_s3_uri("s3n://bucket/key")


# ---------------------------------------------------------------------------
# localize() — yield a local path for any Blob
#
# Restore-side consumers (``psql -f``, ``pg_restore``) require a real
# file.  ``localize()`` adapts both backends to that contract without
# forcing the caller to branch on scheme.
# ---------------------------------------------------------------------------


def test_localize_local_blob_yields_underlying_path(tmp_path):
    """LocalBlob is zero-copy: the yielded path IS the real file."""
    path = tmp_path / "pre_data.sql"
    path.write_bytes(b"CREATE TABLE x ();")
    blob = LocalBlob(str(path))

    with localize(blob) as p:
        # Same path — not a temp copy.
        assert p == str(path)
        # Original file still present, contents intact.
        assert open(p, "rb").read() == b"CREATE TABLE x ();"

    # Local file is NOT unlinked on exit — it's not ours to delete.
    assert path.exists()


def test_localize_local_blob_preserves_file_on_exception(tmp_path):
    """A raise inside the ``with`` must not delete the caller's file."""
    path = tmp_path / "data.bin"
    path.write_bytes(b"important")
    blob = LocalBlob(str(path))

    with pytest.raises(RuntimeError):
        with localize(blob):
            raise RuntimeError("boom")

    assert path.exists()
    assert path.read_bytes() == b"important"


def test_localize_s3_blob_downloads_to_temp_file():
    """S3Blob is materialized to a real, readable temp file."""
    client, stub = _stub_client()
    payload = b"\x00\x01\x02pg_restore custom format payload\xff"
    stub.add_response(
        "get_object",
        {"Body": io.BytesIO(payload), "ContentLength": len(payload)},
        expected_params={"Bucket": "b", "Key": "post_data.dump"},
    )
    blob = S3Blob("b", "post_data.dump", client=client)

    with localize(blob) as p:
        assert os.path.isfile(p)
        # Must be a different path from blob.uri (blob.uri is s3://).
        assert not p.startswith("s3://")
        with open(p, "rb") as f:
            assert f.read() == payload
        captured_path = p

    # Temp file is cleaned up on exit.
    assert not os.path.exists(captured_path)
    stub.assert_no_pending_responses()


def test_localize_s3_blob_cleans_up_on_exception():
    """Temp file is unlinked even when the ``with`` block raises."""
    client, stub = _stub_client()
    payload = b"partial"
    stub.add_response(
        "get_object",
        {"Body": io.BytesIO(payload), "ContentLength": len(payload)},
        expected_params={"Bucket": "b", "Key": "pre_data.sql"},
    )
    blob = S3Blob("b", "pre_data.sql", client=client)

    captured_path = None
    with pytest.raises(ValueError, match="planned"):
        with localize(blob) as p:
            captured_path = p
            assert os.path.isfile(p)
            raise ValueError("planned")

    assert captured_path is not None
    assert not os.path.exists(captured_path)


def test_localize_s3_blob_streams_large_payload():
    """Large S3 payloads are chunk-read, not slurped into RAM in one go.

    We can't observe RSS in a unit test, but we can verify correctness
    on a payload bigger than the stub's default Body size: 3 MiB here
    straddles the 1 MiB localize chunk boundary multiple times.
    """
    client, stub = _stub_client()
    payload = (b"abcdefgh" * 128) * (3 * 1024)  # ~3 MiB, 8-byte repeats
    stub.add_response(
        "get_object",
        {"Body": io.BytesIO(payload), "ContentLength": len(payload)},
        expected_params={"Bucket": "b", "Key": "big.dump"},
    )
    blob = S3Blob("b", "big.dump", client=client)

    with localize(blob) as p:
        with open(p, "rb") as f:
            assert f.read() == payload
    stub.assert_no_pending_responses()


def test_localize_s3_blob_missing_temp_unlink_is_safe():
    """If something else removed the temp file, cleanup must not raise.

    Simulates a race where an external process cleans ``/tmp`` between
    the ``yield`` and the ``finally`` — our unlink catches
    FileNotFoundError rather than propagating it to the caller.
    """
    client, stub = _stub_client()
    stub.add_response(
        "get_object",
        {"Body": io.BytesIO(b"x"), "ContentLength": 1},
        expected_params={"Bucket": "b", "Key": "k"},
    )
    blob = S3Blob("b", "k", client=client)

    with localize(blob) as p:
        # Preemptively unlink the temp file — the context manager's
        # finally-block must tolerate this.
        os.unlink(p)
        assert not os.path.exists(p)
    # No exception raised on context exit.


# ---------------------------------------------------------------------------
# Background part uploads (upload_threads > 0)
# ---------------------------------------------------------------------------


class _FakeS3:
    """Thread-safe in-memory S3 client that records what happened, and when."""

    def __init__(self, *, delay=0.0, fail_part=None, gate=None, corrupt=False):
        import threading

        self.lock = threading.Lock()
        self.delay = delay
        self.fail_part = fail_part
        self.gate = gate  # an Event every upload_part waits for, if given
        self.parts: dict[int, bytes] = {}
        self.events: list[str] = []
        self.in_flight = 0
        self.max_in_flight = 0
        self.in_flight_at_abort: list[int] = []
        self.upload_threads: set[str] = set()
        self.completed = None
        self.objects: dict[str, bytes] = {}
        self.corrupt = corrupt  # flip a byte "in transit", as a bad network would
        self.create_kwargs: dict = {}
        self.sent_checksums: dict[int, str | None] = {}

    def create_multipart_upload(self, **kw):
        self.create_kwargs = kw
        return {"UploadId": "UP"}

    def upload_part(self, *, Body, PartNumber, **kw):
        import threading
        import time

        with self.lock:
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
            self.upload_threads.add(threading.current_thread().name)
        try:
            if self.gate is not None:
                assert self.gate.wait(10), "gate never opened"
            if self.delay:
                # later parts finish first, so ordering bugs would show up
                time.sleep(self.delay / PartNumber)
            if PartNumber == self.fail_part:
                raise RuntimeError(f"boom on part {PartNumber}")
            received = bytes(Body)
            if self.corrupt:
                received = bytes([received[0] ^ 0xFF]) + received[1:]
            # Like S3: a checksum that does not match the bytes received is refused.
            sent = kw.get("ChecksumCRC32")
            with self.lock:
                self.sent_checksums[PartNumber] = sent
            if sent is not None and sent != _expected_crc32(received):
                raise ClientError(
                    {"Error": {"Code": "BadDigest", "Message": "checksum mismatch"}},
                    "UploadPart",
                )
            with self.lock:
                self.parts[PartNumber] = received
                self.events.append(f"part{PartNumber}")
            return {"ETag": f"e{PartNumber}"}
        finally:
            with self.lock:
                self.in_flight -= 1

    def complete_multipart_upload(self, *, MultipartUpload, **kw):
        with self.lock:
            self.events.append("complete")
            self.completed = MultipartUpload["Parts"]
        return {}

    def abort_multipart_upload(self, **kw):
        with self.lock:
            self.events.append("abort")
            self.in_flight_at_abort.append(self.in_flight)
        return {}

    def put_object(self, *, Key, Body, **kw):
        self.objects[Key] = bytes(Body)
        return {}


def _expected_crc32(data: bytes) -> str:
    """CRC32 as S3 wants it, computed independently of the code under test."""
    import base64
    import binascii

    return base64.b64encode((binascii.crc32(data) & 0xFFFFFFFF).to_bytes(4, "big")).decode()


def _write_all(client, data: bytes, *, threads, chunk=7):
    blob = S3Blob("b", "k", client=client, part_size=16, upload_threads=threads)
    with blob.open_write() as sink:
        for i in range(0, len(data), chunk):
            sink.write(data[i : i + chunk])


@pytest.mark.parametrize("threads", [0, 1, 2, 4])
def test_s3_background_upload_keeps_part_order(tiny_part_size, threads):
    """Whatever finishes first, the parts are reassembled in order."""
    client = _FakeS3(delay=0.02)
    data = bytes(range(256)) * 2  # 512 bytes -> 32 parts of 16 bytes
    _write_all(client, data, threads=threads)
    numbers = [p["PartNumber"] for p in client.completed]
    assert numbers == list(range(1, 33))
    assert b"".join(client.parts[n] for n in numbers) == data
    assert [p["ETag"] for p in client.completed] == [f"e{n}" for n in numbers]


def test_s3_zero_threads_uploads_in_the_calling_thread(tiny_part_size):
    import threading

    client = _FakeS3()
    _write_all(client, b"x" * 40, threads=0)
    assert client.upload_threads == {threading.current_thread().name}


def test_s3_threads_upload_off_the_calling_thread(tiny_part_size):
    import threading

    client = _FakeS3()
    _write_all(client, b"x" * 40, threads=2)
    assert threading.current_thread().name not in client.upload_threads
    assert all(n.startswith("pgfanout-s3-upload") for n in client.upload_threads)


def test_s3_writer_keeps_reading_while_a_part_is_uploading(tiny_part_size):
    """write() must return while an upload is still in flight (the whole point)."""
    import threading

    gate = threading.Event()
    client = _FakeS3(gate=gate)
    blob = S3Blob("b", "k", client=client, part_size=16, upload_threads=1)
    writer = blob.open_write()
    sink = writer.__enter__()
    done = threading.Event()

    def feed():
        sink.write(b"a" * 16)  # a full part -> upload starts and blocks on the gate
        sink.write(b"b" * 10)  # must not wait for that upload
        done.set()

    t = threading.Thread(target=feed)
    t.start()
    try:
        assert done.wait(5), "write() blocked on the in-flight upload"
        assert client.parts == {}  # the first part is still uploading
    finally:
        gate.set()
        t.join(5)
        writer.__exit__(None, None, None)
    assert b"".join(client.parts[n] for n in sorted(client.parts)) == b"a" * 16 + b"b" * 10


@pytest.mark.parametrize("threads", [1, 2, 3])
def test_s3_in_flight_parts_are_bounded(tiny_part_size, threads):
    client = _FakeS3(delay=0.01)
    _write_all(client, b"z" * 400, threads=threads)
    assert 1 <= client.max_in_flight <= threads


def test_s3_failed_background_upload_aborts_after_in_flight_parts_finish(tiny_part_size):
    client = _FakeS3(delay=0.01, fail_part=2)
    with pytest.raises(RuntimeError, match="boom on part 2"):
        _write_all(client, b"q" * 200, threads=2)
    assert client.completed is None
    assert "complete" not in client.events
    # abort runs once, and only after no upload is still running
    assert client.events.count("abort") == 1
    assert client.in_flight == 0
    assert client.events[-1] == "abort"


def test_s3_exception_in_with_block_stops_uploads_then_aborts(tiny_part_size):
    client = _FakeS3(delay=0.01)
    blob = S3Blob("b", "k", client=client, part_size=16, upload_threads=2)
    with pytest.raises(ValueError, match="stop"):
        with blob.open_write() as sink:
            sink.write(b"x" * 100)
            raise ValueError("stop")
    assert client.events.count("abort") == 1
    assert client.events[-1] == "abort"
    assert client.completed is None


def test_s3_empty_object_with_threads_still_uses_put_object(tiny_part_size):
    client = _FakeS3()
    _write_all(client, b"", threads=2)
    assert client.objects == {"k": b""}
    assert client.completed is None


def test_s3_upload_threads_env(monkeypatch):
    from pgfanout import storage

    monkeypatch.delenv(storage.S3_UPLOAD_THREADS_ENV, raising=False)
    assert S3Blob("b", "k", client=object())._upload_threads == storage.S3_DEFAULT_UPLOAD_THREADS
    monkeypatch.setenv(storage.S3_UPLOAD_THREADS_ENV, "0")
    assert S3Blob("b", "k", client=object())._upload_threads == 0
    monkeypatch.setenv(storage.S3_UPLOAD_THREADS_ENV, "4")
    assert S3Blob("b", "k", client=object())._upload_threads == 4
    # an explicit argument wins over the environment
    assert S3Blob("b", "k", client=object(), upload_threads=2)._upload_threads == 2
    monkeypatch.setenv(storage.S3_UPLOAD_THREADS_ENV, "16")  # no upper limit
    assert S3Blob("b", "k", client=object())._upload_threads == 16
    for bad in ("x", "-1"):
        monkeypatch.setenv(storage.S3_UPLOAD_THREADS_ENV, bad)
        with pytest.raises(ValueError, match=storage.S3_UPLOAD_THREADS_ENV):
            S3Blob("b", "k", client=object())


def test_s3_memory_is_bounded_when_all_upload_slots_are_busy(monkeypatch):
    """With every slot busy the writer must block *before* copying another part.

    The documented bound is part_size * (threads + 1); an extra slice and copy
    taken before the wait used to push the peak to about five parts.
    """
    import threading
    import tracemalloc

    from pgfanout import storage

    monkeypatch.setattr(storage, "S3_MIN_PART_SIZE", 1)
    part, threads, chunk = 1 << 20, 2, 64 << 10
    gate = threading.Event()  # closed: uploads never finish, so the slots stay full
    client = _FakeS3(gate=gate)
    blob = S3Blob("b", "k", client=client, part_size=part, upload_threads=threads)
    writer = blob.open_write()
    sink = writer.__enter__()
    finished = threading.Event()

    def feed():
        for _ in range(8 * (part // chunk)):  # 8 parts' worth, so it must block
            sink.write(b"\0" * chunk)
        finished.set()

    tracemalloc.start()
    t = threading.Thread(target=feed)
    t.start()
    try:
        assert not finished.wait(1.5), "the writer should be blocked on full upload slots"
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
        gate.set()
        t.join(10)
        writer.__exit__(None, None, None)
    assert peak <= (threads + 1.5) * part, f"peak {peak / part:.1f} parts, expected <= 3.5"


def test_s3_one_huge_write_does_not_buffer_the_whole_write(monkeypatch):
    """A single write much larger than a part is cut into parts as it goes."""
    import threading
    import tracemalloc

    from pgfanout import storage

    monkeypatch.setattr(storage, "S3_MIN_PART_SIZE", 1)
    part = 1 << 20
    gate = threading.Event()
    client = _FakeS3(gate=gate)
    blob = S3Blob("b", "k", client=client, part_size=part, upload_threads=1)
    writer = blob.open_write()
    sink = writer.__enter__()
    big = bytes(16 * part)
    tracemalloc.start()
    t = threading.Thread(target=lambda: sink.write(big))
    t.start()
    try:
        t.join(1.5)
        peak = tracemalloc.get_traced_memory()[1]
    finally:
        tracemalloc.stop()
        gate.set()
        t.join(10)
        writer.__exit__(None, None, None)
    # one part filling + one in flight, never the 16 parts of the write
    assert peak <= 3.5 * part, f"peak {peak / part:.1f} parts"


_MAIN_THREAD_ID = threading.get_ident()


def _sigint_main_thread():
    """Deliver a real SIGINT to the main thread, so a blocked wait there is interrupted.

    ``_thread.interrupt_main`` only sets a flag and does not wake a thread that is
    blocked waiting, so it would fire after the wait rather than during it.
    """
    signal.pthread_kill(_MAIN_THREAD_ID, signal.SIGINT)


def test_s3_interrupt_while_stopping_uploads_still_aborts_and_keeps_the_error(tiny_part_size):
    """A Ctrl-C during the wait must not skip the abort or hide the original error.

    The interrupt is delivered to the main thread while ``shutdown(wait=True)``
    is genuinely blocked on uploads that are held by a gate, so the wait itself
    is what gets interrupted, and the abort must still come after every part
    has finished.
    """
    import threading

    gate = threading.Event()
    client = _FakeS3(gate=gate)
    blob = S3Blob("b", "k", client=client, part_size=16, upload_threads=2)
    timers = [
        threading.Timer(0.3, _sigint_main_thread),  # lands inside the wait
        threading.Timer(0.8, gate.set),  # uploads finish after the interrupt
    ]
    try:
        with pytest.raises(ValueError, match="original failure"):
            with blob.open_write() as sink:
                sink.write(b"x" * 40)  # parts are in flight, held by the gate
                deadline = time.monotonic() + 5
                while client.in_flight < 2 and time.monotonic() < deadline:
                    time.sleep(0.01)
                assert client.in_flight == 2
                for t in timers:
                    t.start()
                raise ValueError("original failure")
    finally:
        for t in timers:
            t.cancel()
        gate.set()
    assert client.in_flight_at_abort == [0]  # nothing was on the wire at abort
    assert client.events.count("abort") == 1
    assert client.events[-1] == "abort"
    assert client.completed is None


def test_s3_interrupt_while_stopping_uploads_is_reraised_without_an_original_error(tiny_part_size):
    """With nothing else failing, the interrupt itself reaches the caller, after the abort."""
    import threading

    gate = threading.Event()
    client = _FakeS3(gate=gate)
    blob = S3Blob("b", "k", client=client, part_size=16, upload_threads=2)
    timers = [
        threading.Timer(0.3, _sigint_main_thread),
        threading.Timer(0.8, gate.set),
    ]
    sink = blob.open_write().__enter__()
    try:
        sink.write(b"x" * 40)
        deadline = time.monotonic() + 5
        while client.in_flight < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        for t in timers:
            t.start()
        with pytest.raises(KeyboardInterrupt):
            sink._stop_uploads()
    finally:
        for t in timers:
            t.cancel()
        gate.set()
    assert client.in_flight == 0  # the wait ran to the end before re-raising


def test_s3_interrupt_before_the_wait_starts_still_aborts_after_uploads_finish(tiny_part_size):
    """An interrupt in the first, non-blocking step of stopping must not skip the wait.

    The step that cancels queued parts runs before any blocking wait, and an
    interrupt there used to escape with the pool and the pending parts already
    forgotten, so the abort ran while uploads were still on the wire.
    """
    gate = threading.Event()
    client = _FakeS3(gate=gate)
    blob = S3Blob("b", "k", client=client, part_size=16, upload_threads=2)
    interrupted = []
    timer = threading.Timer(0.5, gate.set)  # uploads finish well after the interrupt
    try:
        with pytest.raises(ValueError, match="original failure"):
            with blob.open_write() as sink:
                sink.write(b"x" * 40)
                deadline = time.monotonic() + 5
                while client.in_flight < 2 and time.monotonic() < deadline:
                    time.sleep(0.01)
                assert client.in_flight == 2
                real_shutdown = sink._pool.shutdown

                def shutdown(*a, **kw):
                    if not interrupted:
                        interrupted.append(True)
                        timer.start()
                        raise KeyboardInterrupt  # lands in the non-blocking step
                    return real_shutdown(*a, **kw)

                sink._pool.shutdown = shutdown
                raise ValueError("original failure")
    finally:
        timer.cancel()
        gate.set()
    assert interrupted
    assert client.in_flight_at_abort == [0]
    assert client.events[-1] == "abort"
    assert client.completed is None


# ---------------------------------------------------------------------------
# Part checksum: our own CRC32 instead of boto3's aws-chunked trailer
# ---------------------------------------------------------------------------


def test_crc32_b64_matches_the_standard_check_value():
    from pgfanout.storage import _crc32_b64

    # CRC-32 of "123456789" is 0xCBF43926, the standard check value.
    assert _crc32_b64(b"123456789") == "y/Q5Jg=="
    assert _crc32_b64(b"") == "AAAAAA=="
    assert _crc32_b64(bytearray(b"123456789")) == "y/Q5Jg=="


@pytest.mark.parametrize("threads", [0, 2])
def test_s3_part_checksum_is_sent_for_every_part_and_repeated_on_complete(tiny_part_size, threads):
    client = _FakeS3(delay=0.01)
    data = bytes(range(256)) * 2  # 32 parts of 16 bytes
    _write_all(client, data, threads=threads)
    assert client.create_kwargs["ChecksumAlgorithm"] == "CRC32"
    numbers = [p["PartNumber"] for p in client.completed]
    assert numbers == list(range(1, 33))
    for p in client.completed:
        part = data[(p["PartNumber"] - 1) * 16 : p["PartNumber"] * 16]
        assert client.sent_checksums[p["PartNumber"]] == _expected_crc32(part)
        assert p["ChecksumCRC32"] == _expected_crc32(part)  # CompleteMultipartUpload needs it


def test_s3_part_checksum_covers_a_short_last_part(tiny_part_size):
    client = _FakeS3()
    data = b"x" * 20  # one 16-byte part and a 4-byte last part
    _write_all(client, data, threads=0)
    assert [client.sent_checksums[n] for n in (1, 2)] == [
        _expected_crc32(b"x" * 16),
        _expected_crc32(b"xxxx"),
    ]


def test_s3_corrupted_part_is_refused_and_the_upload_aborted(tiny_part_size):
    """The point of the checksum: bytes damaged on the way are not stored."""
    client = _FakeS3(corrupt=True)
    with pytest.raises(ClientError, match="BadDigest"):
        _write_all(client, b"x" * 40, threads=2)
    assert client.completed is None
    assert client.events[-1] == "abort"


def test_s3_part_upload_avoids_botocores_aws_chunked_path(tiny_part_size):
    """What actually goes on the wire: the part body as plain bytes with our checksum
    header, not wrapped in aws-chunked with a trailing checksum (the slow path)."""
    from botocore.awsrequest import AWSResponse
    from botocore.httpchecksum import AwsChunkedWrapper

    seen = {}

    class _EmptyBody:
        content = b""

        def stream(self, *a, **k):
            return iter(())

    def capture(request, **_):
        seen["method"] = request.method
        seen["headers"] = {
            k.lower(): v.decode() if isinstance(v, bytes) else v for k, v in request.headers.items()
        }
        seen["body"] = request.body
        return AWSResponse(request.url, 200, {"ETag": '"e1"'}, _EmptyBody())

    client = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="AKIATEST",
        aws_secret_access_key="secret",
    )
    client.meta.events.register("before-send.s3.UploadPart", capture)
    body = b"y" * 40
    writer = S3Blob("b", "k", client=client, part_size=tiny_part_size)
    w = writer.open_write()
    w._upload_id = "UP1"
    part = w._upload_part(1, body)
    headers = seen["headers"]
    assert seen["method"] == "PUT"
    assert headers["x-amz-checksum-crc32"] == _expected_crc32(body)
    assert "aws-chunked" not in headers.get("content-encoding", "")
    assert "x-amz-trailer" not in headers
    assert not isinstance(seen["body"], AwsChunkedWrapper)
    assert seen["body"].read() == body  # the part itself, unwrapped
    assert part["ChecksumCRC32"] == _expected_crc32(body)


@pytest.fixture
def no_endpoint_env(monkeypatch):
    """No S3 endpoint from the environment, so each test sets exactly the one it checks."""
    for var in ("AWS_ENDPOINT_URL_S3", "AWS_S3_ENDPOINT_URL", "AWS_ENDPOINT_URL"):
        monkeypatch.delenv(var, raising=False)
    return monkeypatch


def _upload_part_headers(client, body, part_size):
    """Run one part through the real writer and return the headers botocore built."""
    from botocore.awsrequest import AWSResponse

    class _EmptyBody:
        content = b""

        def stream(self, *a, **k):
            return iter(())

    seen = {}

    def capture(request, **_):
        seen["headers"] = {
            k.lower(): v.decode() if isinstance(v, bytes) else v for k, v in request.headers.items()
        }
        return AWSResponse(request.url, 200, {"ETag": '"e1"'}, _EmptyBody())

    client.meta.events.register("before-send.s3.UploadPart", capture)
    w = S3Blob("b", "k", client=client, part_size=part_size).open_write()
    w._upload_id = "UP1"
    w._upload_part(1, body)
    return seen["headers"]


@pytest.mark.parametrize(
    ("endpoint", "signed"),
    [
        (None, False),  # AWS, which is HTTPS
        ("https://s3.example.invalid", False),
        ("http://127.0.0.1:9", True),  # plain HTTP keeps its payload signature
    ],
)
def test_s3_payload_is_signed_only_over_plain_http(
    endpoint, signed, no_endpoint_env, tiny_part_size
):
    """Each part carries our CRC32, so over TLS botocore need not SHA-256 the whole body."""
    import hashlib

    client = make_s3_client(
        endpoint_url=endpoint, aws_access_key_id="AKIATEST", aws_secret_access_key="secret"
    )
    body = b"z" * 64
    headers = _upload_part_headers(client, body, tiny_part_size)
    assert headers["x-amz-checksum-crc32"] == _expected_crc32(body)  # still verified by S3
    expected = hashlib.sha256(body).hexdigest() if signed else "UNSIGNED-PAYLOAD"
    assert headers["x-amz-content-sha256"] == expected


@pytest.mark.parametrize("name", ["AWS_ENDPOINT_URL_S3", "AWS_S3_ENDPOINT_URL", "AWS_ENDPOINT_URL"])
@pytest.mark.parametrize(
    ("url", "signed"), [("https://s3.example.invalid", False), ("http://127.0.0.1:9", True)]
)
def test_s3_payload_signing_follows_the_env_endpoint(
    name, url, signed, no_endpoint_env, tiny_part_size
):
    no_endpoint_env.setenv(name, url)
    client = make_s3_client(aws_access_key_id="AKIATEST", aws_secret_access_key="secret")
    headers = _upload_part_headers(client, b"q" * 8, tiny_part_size)
    assert (headers["x-amz-content-sha256"] != "UNSIGNED-PAYLOAD") is signed


def test_s3_payload_signing_off_is_client_wide_over_https(no_endpoint_env):
    """The botocore option covers every request on the client, not only the part uploads."""
    from botocore.awsrequest import AWSResponse

    class _Body:
        content = b"<r/>"

        def stream(self, *a, **k):
            return iter([b"<r/>"])

    sent = {}

    def capture(request, event_name, **_):
        value = request.headers["X-Amz-Content-SHA256"]
        sent[event_name.rsplit(".", 1)[-1]] = value.decode() if isinstance(value, bytes) else value
        return AWSResponse(request.url, 200, {}, _Body())

    client = make_s3_client(
        endpoint_url="https://s3.example.invalid",
        aws_access_key_id="AKIATEST",
        aws_secret_access_key="secret",
    )
    client.meta.events.register("before-send.s3.*", capture)
    parts = [{"PartNumber": 1, "ETag": "e", "ChecksumCRC32": "AAAAAA=="}]
    client.complete_multipart_upload(
        Bucket="b", Key="k", UploadId="u", MultipartUpload={"Parts": parts}
    )
    client.get_object(Bucket="b", Key="k")
    client.delete_object(Bucket="b", Key="k")
    assert set(sent.values()) == {"UNSIGNED-PAYLOAD"}
    assert set(sent) == {"CompleteMultipartUpload", "GetObject", "DeleteObject"}


def test_s3_an_empty_endpoint_variable_means_aws(no_endpoint_env, tiny_part_size):
    no_endpoint_env.setenv("AWS_ENDPOINT_URL", "")  # boto3 reads that as unset: AWS, over HTTPS
    client = make_s3_client(aws_access_key_id="AKIATEST", aws_secret_access_key="secret")
    headers = _upload_part_headers(client, b"q" * 8, tiny_part_size)
    assert headers["x-amz-content-sha256"] == "UNSIGNED-PAYLOAD"


@pytest.mark.parametrize(
    "endpoint", [None, "https://ceph.example.invalid:7480", "http://127.0.0.1:9"]
)
def test_s3_payload_signing_keeps_the_users_s3_settings(endpoint, no_endpoint_env, tmp_path):
    """A path-style or accelerate setting in ~/.aws/config must survive our s3 option."""
    config = tmp_path / "config"
    config.write_text("[default]\ns3 =\n    addressing_style = path\n")
    no_endpoint_env.setenv("AWS_CONFIG_FILE", str(config))
    no_endpoint_env.setattr(boto3, "DEFAULT_SESSION", None)  # a new session reads the file
    client = make_s3_client(
        endpoint_url=endpoint, aws_access_key_id="AKIATEST", aws_secret_access_key="secret"
    )
    assert client.meta.config.s3["addressing_style"] == "path"


@pytest.mark.parametrize(("pool", "expected"), [(None, 10), (24, 24)])
def test_s3_client_pool_size_keeps_the_unsigned_payload_option(pool, expected, no_endpoint_env):
    """A bigger connection pool must not drop payload_signing_enabled (one Config for both)."""
    client = make_s3_client(
        endpoint_url="https://s3.example.invalid",
        aws_access_key_id="AKIATEST",
        aws_secret_access_key="secret",
        max_pool_connections=pool,
    )
    assert client.meta.config.max_pool_connections == expected  # botocore's default is 10
    assert client.meta.config.s3["payload_signing_enabled"] is False


# ---------------------------------------------------------------------------
# Parallel reader (a restore's S3 data path)
# ---------------------------------------------------------------------------


class _RangeBody:
    def __init__(self, data):
        self._data = data
        self.closed = False

    def read(self, n=None):
        return self._data if n is None else self._data[:n]

    def close(self):
        self.closed = True


class _FakeObject:
    """An S3 client holding one object: HeadObject and ranged GetObjects."""

    def __init__(
        self,
        data,
        *,
        delay=0.0,
        fail_at=None,
        short_at=None,
        other_etag_from=None,
        total=None,
    ):
        import threading

        self.data = data
        self.delay = delay  # per ranged request
        self.fail_at = fail_at
        self.short_at = short_at
        self.other_etag_from = other_etag_from
        self.total = len(data) if total is None else total  # as Content-Range reports it
        self.heads = 0
        self.lock = threading.Lock()
        self.ranges: list[tuple[int, int]] = []
        self.in_flight = 0
        self.max_in_flight = 0
        self.bodies: list[_RangeBody] = []

    def head_object(self, **_):
        self.heads += 1
        return {"ContentLength": len(self.data), "ETag": '"v1"'}

    def get_object(self, *, Range, **_):
        start, end = (int(x) for x in Range.removeprefix("bytes=").split("-"))
        with self.lock:
            self.ranges.append((start, end))
            self.in_flight += 1
            self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            time.sleep(self.delay)
            if start == self.fail_at:
                raise ClientError({"Error": {"Code": "InternalError", "Message": "x"}}, "GetObject")
            chunk = self.data[start : end + 1]
            if start == self.short_at:
                chunk = chunk[:-1]
            etag = (
                '"v1"' if self.other_etag_from is None or start < self.other_etag_from else '"v2"'
            )
            body = _RangeBody(chunk)
            with self.lock:
                self.bodies.append(body)
            return {
                "Body": body,
                "ETag": etag,
                "ContentRange": f"bytes {start}-{start + len(chunk) - 1}/{self.total}",
            }
        finally:
            with self.lock:
                self.in_flight -= 1


def _stream(client, *, threads=3, chunk=10, size=None):
    """Open a reader; the size is known (as a restore's size hint is) unless *size* is 0."""
    size = len(client.data) if size is None else size
    return S3Blob("b", "k", client=client, read_threads=threads, read_chunk_size=chunk).open_stream(
        size
    )


def _drain(reader, step):
    out = bytearray()
    while chunk := reader.read(step):
        out += chunk
    return bytes(out)


def _drain_n(reader, n):
    """Read about *n* bytes, a few at a time, and stop."""
    out = bytearray()
    while len(out) < n and (chunk := reader.read(5)):
        out += chunk
    return bytes(out)


@pytest.mark.parametrize("size", [0, 1, 9, 10, 11, 100, 107])
@pytest.mark.parametrize("step", [None, 1, 7, 10, 33, 1000])
def test_s3_parallel_reader_returns_the_object_in_order(size, step):
    data = (bytes(range(256)) * 2)[:size]
    with _stream(_FakeObject(data)) as r:
        out = r.read() if step is None else _drain(r, step)
        assert r.read(5) == b""  # at the end it stays at the end
    assert out == data


def test_s3_parallel_reader_fetches_each_range_once_with_threads_in_flight():
    data = os.urandom(200)
    client = _FakeObject(data, delay=0.02)
    with _stream(client, threads=3, chunk=10) as r:
        assert _drain(r, 5) == data
    ranges = sorted(client.ranges)
    assert ranges[0][0] == 0 and ranges[-1][1] == len(data) - 1
    assert [b + 1 for _, b in ranges[:-1]] == [a for a, _ in ranges[1:]]
    assert 2 <= client.max_in_flight <= 3


def test_s3_parallel_reader_asks_for_the_size_only_when_it_is_not_known():
    data = os.urandom(55)
    client = _FakeObject(data)
    with _stream(client) as r:
        assert _drain(r, 7) == data
    assert client.heads == 0
    with _stream(client, size=0) as r:
        assert _drain(r, 7) == data
    assert client.heads == 1


def test_s3_parallel_reader_notices_an_object_that_changed_size():
    client = _FakeObject(os.urandom(100), total=120)  # the store says the object is longer now
    with _stream(client, threads=2, chunk=10) as r, pytest.raises(OSError, match="changed while"):
        _drain(r, 5)


def test_s3_parallel_reader_closes_every_range_body():
    client = _FakeObject(os.urandom(100))
    with _stream(client) as r:
        assert len(_drain(r, 10)) == 100
    assert client.bodies and all(body.closed for body in client.bodies)


def test_s3_parallel_reader_stops_fetching_once_closed():
    client = _FakeObject(os.urandom(2000), delay=0.02)
    with _stream(client, threads=2, chunk=10) as r:
        assert len(_drain_n(r, 40)) == 40  # a few ranges in
    time.sleep(0.2)  # whatever was already on the wire has finished by now
    asked = len(client.ranges)
    time.sleep(0.2)
    assert len(client.ranges) == asked < 200
    with pytest.raises(ValueError, match="closed"):
        r.read(1)


def test_s3_parallel_reader_raises_a_failed_range_where_it_is_read():
    client = _FakeObject(os.urandom(100), fail_at=40)
    with _stream(client, threads=2, chunk=10) as r:
        assert len(_drain_n(r, 40)) == 40  # everything before the failed range is fine
        with pytest.raises(ClientError, match="InternalError"):
            _drain(r, 5)
        with pytest.raises(ClientError, match="InternalError"):  # it does not skip the range
            r.read(5)


def test_s3_parallel_reader_notices_an_object_replaced_while_it_is_read():
    client = _FakeObject(os.urandom(100), other_etag_from=50)
    with _stream(client, threads=2, chunk=10) as r:
        _drain_n(r, 50)
        with pytest.raises(OSError, match="changed while"):
            _drain(r, 5)


def test_s3_parallel_reader_treats_a_short_range_as_an_error():
    client = _FakeObject(os.urandom(100), short_at=40)
    with _stream(client, threads=2, chunk=10) as r:
        _drain_n(r, 40)
        with pytest.raises(OSError, match="short read"):
            _drain(r, 5)


def test_s3_read_threads_default(monkeypatch):
    from pgfanout.storage import _S3ParallelReader

    monkeypatch.delenv(storage.S3_READ_THREADS_ENV, raising=False)
    reader = S3Blob("b", "k", client=_FakeObject(b"x")).open_stream()
    assert isinstance(reader, _S3ParallelReader)
    assert reader._threads == storage.S3_DEFAULT_READ_THREADS


@pytest.mark.parametrize(("value", "threads"), [("0", None), ("1", None), ("2", 2), ("4", 4)])
def test_s3_read_threads_env_sets_the_connections_per_part(value, threads, monkeypatch):
    from pgfanout.storage import _S3ParallelReader, _S3StreamReader

    monkeypatch.setenv(storage.S3_READ_THREADS_ENV, value)
    reader = S3Blob("b", "k", client=_FakeObject(b"x")).open_stream()
    if threads is None:
        assert isinstance(reader, _S3StreamReader)  # a plain stream: no parallel reads
    else:
        assert isinstance(reader, _S3ParallelReader) and reader._threads == threads


def test_s3_read_threads_have_no_upper_limit(monkeypatch):
    from pgfanout.storage import _S3ParallelReader

    monkeypatch.setenv(storage.S3_READ_THREADS_ENV, "16")
    reader = S3Blob("b", "k", client=_FakeObject(b"x")).open_stream()
    assert isinstance(reader, _S3ParallelReader) and reader._threads == 16


def test_s3_client_pool_grows_with_the_upload_threads(monkeypatch):
    seen = []
    monkeypatch.setattr(storage, "make_s3_client", lambda **kw: seen.append(kw) or object())
    monkeypatch.setenv(storage.S3_READ_THREADS_ENV, "1")
    monkeypatch.setenv(storage.S3_UPLOAD_THREADS_ENV, "16")
    S3Blob("b", "k")._get_client()
    assert seen == [{"max_pool_connections": 18}]


def test_s3_client_pool_grows_with_the_read_threads(monkeypatch):
    seen = []
    monkeypatch.setattr(storage, "make_s3_client", lambda **kw: seen.append(kw) or object())
    monkeypatch.setenv(storage.S3_READ_THREADS_ENV, "16")
    S3Blob("b", "k")._get_client()
    monkeypatch.setenv(storage.S3_READ_THREADS_ENV, "4")
    S3Blob("b", "k")._get_client()
    assert seen == [{"max_pool_connections": 18}, {"max_pool_connections": None}]


def test_s3_read_threads_env_is_validated(monkeypatch):
    for bad in ("x", "-1"):
        monkeypatch.setenv(storage.S3_READ_THREADS_ENV, bad)
        with pytest.raises(ValueError, match=storage.S3_READ_THREADS_ENV):
            S3Blob("b", "k", client=_FakeObject(b"x"))


def test_copy_part_reads_an_s3_part_through_the_parallel_reader_with_its_size(monkeypatch):
    """The restore hands the part size it already has to the reader, so no HEAD is sent."""
    from unittest.mock import MagicMock

    from pgfanout import parallel_restore

    data = os.urandom(95)
    client = _FakeObject(data)
    blob = S3Blob("b", "k", client=client, read_threads=3, read_chunk_size=10)
    got = {}

    def fake_relay(cmd, source, **kw):
        got["bytes"] = _drain(source, 7)

    monkeypatch.setattr(parallel_restore, "stream_source_to_subprocess", fake_relay)
    conn = MagicMock()
    conn.psql_args.return_value = ["psql"]
    results: dict = {}
    parallel_restore.copy_part(conn, '"public"."t"', blob, 1, results, len(data))
    assert results[1]["status"] == "ok"
    assert got["bytes"] == data
    assert client.heads == 0 and client.ranges  # sized by the caller, read as ranges


def test_open_stream_of_a_local_blob_is_a_plain_read(tmp_path):
    path = tmp_path / "part1.bin"
    path.write_bytes(b"abc" * 100)
    with LocalBlob(str(path)).open_stream() as f:
        assert f.read() == b"abc" * 100
