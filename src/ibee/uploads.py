# IBEE hand layer (listed in .fernignore).
"""Upload one file with an upload link: ``client.upload_file(bucket, key, file)``.

The helper does the three steps the contract describes for ``createObjectUploadLink``:

1. read the file and compute its size and SHA-256 (base64, as the contract asks);
2. call the generated ``object_storage.create_object_upload_link`` with them;
3. ``PUT`` the file to the link with exactly the headers in the answer.

The file goes to the workspace's S3 host, never through the API, and the API token is
not sent with it. Nothing is checked before sending: the server decides the size limit
(one link carries at most ``max_bytes``) and refuses what it does not accept, and a
refused ``PUT`` raises :class:`ibee.core.api_error.ApiError` with the S3 gateway's
answer unchanged. Confirm the result with ``object_storage.get_object_metadata``.
"""

import asyncio
import base64
import dataclasses
import hashlib
import inspect
import os
import threading
import typing
from concurrent.futures import CancelledError

import httpx

from .core.api_error import ApiError

try:
    import sniffio
except ImportError:
    _async_library = None  # Trio installs sniffio as a dependency.
else:
    _async_library = sniffio.current_async_library

#: A path, the bytes themselves, or an open binary file.
FileInput = typing.Union[str, "os.PathLike[str]", bytes, bytearray, memoryview, typing.BinaryIO]

# A path such as a pipe can report zero size and never reach EOF.
_MAX_LINK_BYTES = 80_000_000
_HASH_BLOCK_BYTES = 1 << 20


@dataclasses.dataclass(frozen=True)
class UploadedObject:
    """What was uploaded: the key, the size and SHA-256 sent, and the S3 gateway's ETag."""

    bucket_name: str
    object_path: str
    size_bytes: int
    checksum_sha256: str
    etag: typing.Optional[str]


def checksum_sha256(data: bytes) -> str:
    """The SHA-256 of ``data``, base64-encoded (44 characters), as upload links take it."""
    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def read_file(file: FileInput) -> bytes:
    """The whole file as bytes (one upload link carries one whole file)."""
    if isinstance(file, (bytes, bytearray, memoryview)):
        return bytes(file)
    if isinstance(file, (str, os.PathLike)):
        return _read_path(file)
    data = file.read()
    if isinstance(data, str):
        raise TypeError("open the file in binary mode ('rb')")
    return bytes(data)


def _check_cancelled(cancelled: threading.Event | None) -> None:
    if cancelled is not None and cancelled.is_set():
        raise CancelledError


def _read_path(file: str | os.PathLike[str], cancelled: threading.Event | None = None) -> bytes:
    _check_cancelled(cancelled)
    with open(file, "rb") as handle:
        # A single sized read for a stable file, including oversized files the
        # server may refuse. Probe one extra byte for growth or unknown size.
        _check_cancelled(cancelled)
        size = max(0, os.fstat(handle.fileno()).st_size)
        _check_cancelled(cancelled)
        data = handle.read(size + 1)
        if len(data) <= size:
            return data
        # Do not follow an unbounded source or sign a truncated prefix.
        _check_cancelled(cancelled)
        tail = handle.read(max(0, _MAX_LINK_BYTES - size))
        _check_cancelled(cancelled)
        if len(data) + len(tail) > _MAX_LINK_BYTES:
            raise OSError("upload source grew beyond the single-link limit")
        return data + tail


def _prepare_path(path: str, cancelled: threading.Event) -> tuple[bytes, str]:
    data = _read_path(path, cancelled)
    _check_cancelled(cancelled)
    if len(data) <= _HASH_BLOCK_BYTES:
        return data, checksum_sha256(data)

    # Bound work after cancellation without making a second copy of the snapshot.
    digest = hashlib.sha256()
    view = memoryview(data)
    for start in range(0, len(view), _HASH_BLOCK_BYTES):
        _check_cancelled(cancelled)
        digest.update(view[start : start + _HASH_BLOCK_BYTES])
    return data, base64.b64encode(digest.digest()).decode("ascii")


def _prepare_file(file: FileInput) -> tuple[bytes, str]:
    data = read_file(file)
    return data, checksum_sha256(data)


async def _prepare_file_async(file: FileInput) -> tuple[bytes, str]:
    # Snapshot mutable buffers before yielding. Caller-owned readers may be thread-affine.
    if isinstance(file, (bytes, bytearray, memoryview)) or not isinstance(file, (str, os.PathLike)):
        return _prepare_file(file)

    # Resolve user-defined __fspath__ here. Only the worker opens and closes the file.
    path = os.fsdecode(file)
    cancelled = threading.Event()
    try:
        if _async_library is not None and _async_library() == "trio":
            import trio

            # Trio renamed the cancellation option after 0.22. Only local work can outlive the task.
            run_sync = trio.to_thread.run_sync
            params = inspect.signature(run_sync).parameters
            cancel = "abandon_on_cancel" if "abandon_on_cancel" in params else "cancellable"
            options: dict[str, typing.Any] = {cancel: True}
            return await run_sync(_prepare_path, path, cancelled, **options)
        return await asyncio.to_thread(_prepare_path, path, cancelled)
    finally:
        # Cancelling the await alone cannot stop a worker already in a system call.
        cancelled.set()


def _put_request(http: httpx.Client | httpx.AsyncClient, link: typing.Any, data: bytes) -> httpx.Request:
    # Client.build_request would merge API credentials, cookies and query
    # parameters into the signed URL. Keep only ordinary HTTP defaults.
    headers = {k: v for k, v in http.headers.items() if k in {"accept", "accept-encoding", "connection", "user-agent"}}
    for name, value in (link.headers or {}).items():
        key = name.lower()
        if key not in {"content-length", "authorization"}:
            headers.pop(key, None)
            headers[name] = value
    return httpx.Request(str(link.method or "PUT"), link.url, content=data, headers=headers)


def _result(bucket_name: str, object_path: str, data: bytes, checksum: str, response: httpx.Response) -> UploadedObject:
    # HTTPX binds the transport stream back to its response, which owns the
    # entire PUT request. Detach the closed stream so serial uploads release
    # each payload immediately instead of waiting for cyclic GC.
    if response.is_closed and response.is_stream_consumed:
        response.stream = httpx.ByteStream(response.content)
    if response.status_code >= 300:
        raise ApiError(status_code=response.status_code, headers=dict(response.headers), body=response.text)
    return UploadedObject(bucket_name, object_path, len(data), checksum, response.headers.get("etag"))


def _http(client: typing.Any) -> typing.Any:
    # The client's own httpx client (same proxies, TLS and timeout settings).
    return client._client_wrapper.httpx_client.httpx_client


def upload_file(
    client: typing.Any,
    bucket_name: str,
    object_path: str,
    file: FileInput,
    *,
    content_type: typing.Optional[str] = None,
    expires: typing.Optional[int] = None,
    workspace_id: typing.Optional[str] = None,
) -> UploadedObject:
    """Upload ``file`` to ``object_path`` in ``bucket_name`` with one upload link (see the module docstring)."""
    data, checksum = _prepare_file(file)
    extra: typing.Dict[str, typing.Any] = {}
    if content_type is not None:
        extra["content_type"] = content_type
    if expires is not None:
        extra["expires"] = expires
    link = client.object_storage.create_object_upload_link(
        bucket_name, object_path, size_bytes=len(data), checksum_sha256=checksum, workspace_id=workspace_id, **extra
    )
    http = _http(client)
    response = http.send(_put_request(http, link, data), auth=None, follow_redirects=False)
    return _result(bucket_name, object_path, data, checksum, response)


async def upload_file_async(
    client: typing.Any,
    bucket_name: str,
    object_path: str,
    file: FileInput,
    *,
    content_type: typing.Optional[str] = None,
    expires: typing.Optional[int] = None,
    workspace_id: typing.Optional[str] = None,
) -> UploadedObject:
    """Async :func:`upload_file`, for :class:`ibee.AsyncIbee`."""
    data, checksum = await _prepare_file_async(file)
    extra: typing.Dict[str, typing.Any] = {}
    if content_type is not None:
        extra["content_type"] = content_type
    if expires is not None:
        extra["expires"] = expires
    link = await client.object_storage.create_object_upload_link(
        bucket_name, object_path, size_bytes=len(data), checksum_sha256=checksum, workspace_id=workspace_id, **extra
    )
    http = _http(client)
    response = await http.send(_put_request(http, link, data), auth=None, follow_redirects=False)
    return _result(bucket_name, object_path, data, checksum, response)
