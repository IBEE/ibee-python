"""Async upload preparation and the boundary between the API and storage."""

import asyncio
import base64
import hashlib
import io
import threading

import httpx
import pytest
from mockapi import WS, Recorder, async_client

from ibee import uploads
from ibee.core.api_error import ApiError

DATA = b"original\x00payload"
SHA = base64.b64encode(hashlib.sha256(DATA).digest()).decode()
LINK = {
    "url": "https://storage.example.test/object",
    "method": "PUT",
    "headers": {"Content-Length": str(len(DATA)), "x-amz-checksum-sha256": SHA},
    "expires_in": 900,
    "max_bytes": 80000000,
}


@pytest.mark.parametrize("backend", ["asyncio", "trio"])
def test_path_read_and_checksum_run_off_loop(tmp_path, monkeypatch, backend):
    path = tmp_path / "source"
    path.write_bytes(DATA)
    caller = threading.get_ident()
    read, checksum = uploads.read_file, uploads.checksum_sha256

    class LocalPath:
        def __fspath__(self):
            assert threading.get_ident() == caller
            return str(path)

    def read_path(file):
        assert threading.get_ident() != caller
        return read(file)

    def hash_data(data):
        assert threading.get_ident() != caller
        return checksum(data)

    def issue_link(request):
        assert threading.get_ident() == caller
        path.write_bytes(b"replaced during link acquisition")
        return httpx.Response(200, json=LINK)

    monkeypatch.setattr(uploads, "read_file", read_path)
    monkeypatch.setattr(uploads, "checksum_sha256", hash_data)
    api = Recorder(issue_link, (200, "", {"ETag": '"mock"'}))
    sdk = async_client(api, workspace_id=WS)

    async def upload():
        return await sdk.upload_file("b", "object", LocalPath(), expires=60)

    result = asyncio.run(upload()) if backend == "asyncio" else pytest.importorskip("trio").run(upload)
    post, put = api.requests
    assert post.method == "POST" and post.headers["authorization"] == "Bearer t"
    assert api.body(0) == {"size_bytes": len(DATA), "checksum_sha256": SHA, "expires": 60}
    assert (put.method, str(put.url), put.content) == ("PUT", LINK["url"], DATA)
    assert "authorization" not in put.headers
    assert put.headers["content-length"] == str(len(DATA))
    assert put.headers["x-amz-checksum-sha256"] == SHA
    assert (result.size_bytes, result.checksum_sha256, result.etag) == (len(DATA), SHA, '"mock"')


def test_cancelling_path_preparation_never_requests_a_link(tmp_path, monkeypatch):
    path = tmp_path / "source"
    path.write_bytes(DATA)
    api = Recorder()
    release = threading.Event()

    async def run():
        loop = asyncio.get_running_loop()
        started = asyncio.Event()

        def hold_checksum(data):
            loop.call_soon_threadsafe(started.set)
            assert release.wait(timeout=5)
            return SHA

        monkeypatch.setattr(uploads, "checksum_sha256", hold_checksum)
        task = asyncio.create_task(async_client(api, workspace_id=WS).upload_file("b", "object", str(path)))
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            task.cancel()
            await asyncio.wait({task}, timeout=2)
            assert task.cancelled()
        finally:
            release.set()

    asyncio.run(run())
    assert api.requests == []


@pytest.mark.parametrize("kind", ["bytearray", "memoryview", "reader"])
def test_caller_owned_inputs_are_snapshotted_before_yielding(kind):
    data = bytearray(DATA)
    caller = threading.get_ident()

    class Reader:
        def read(self):
            assert threading.get_ident() == caller
            return data

    source = {"bytearray": data, "memoryview": memoryview(data), "reader": Reader()}[kind]
    api = Recorder((200, LINK), (200, ""))

    async def respond(request):
        await asyncio.sleep(0)
        return api(request)

    async def run():
        asyncio.get_running_loop().call_soon(data.reverse)
        await async_client(respond, workspace_id=WS).upload_file("b", "object", source)

    asyncio.run(run())
    assert api.body(0) == {"size_bytes": len(DATA), "checksum_sha256": SHA}
    assert api.requests[1].content == DATA


def test_preparation_errors_make_no_requests(tmp_path):
    api = Recorder()
    sdk = async_client(api, workspace_id=WS)
    with pytest.raises(FileNotFoundError):
        asyncio.run(sdk.upload_file("b", "object", tmp_path / "missing"))
    with pytest.raises(TypeError, match="binary mode"):
        asyncio.run(sdk.upload_file("b", "object", io.StringIO("text")))
    assert api.requests == []


def test_storage_refusal_is_preserved(tmp_path):
    path = tmp_path / "source"
    path.write_bytes(DATA)
    api = Recorder((200, LINK), (403, "<Denied/>", {"request-id": "mock"}))
    with pytest.raises(ApiError) as info:
        asyncio.run(async_client(api, workspace_id=WS).upload_file("b", "object", path))
    assert (info.value.status_code, info.value.body, info.value.headers["request-id"]) == (403, "<Denied/>", "mock")
    assert [r.method for r in api.requests] == ["POST", "PUT"]
