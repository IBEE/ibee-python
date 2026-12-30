"""Async upload preparation and the boundary between the API and storage."""

import asyncio
import base64
import gc
import hashlib
import io
import sys
import threading
import weakref
from types import SimpleNamespace

import httpx
import pytest
from mockapi import BASE, WS, Recorder, async_client

from ibee import AsyncIbee, Ibee, uploads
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

    class LocalPath:
        def __fspath__(self):
            assert threading.get_ident() == caller
            return str(path)

    def open_path(file, mode):
        assert threading.get_ident() != caller
        return open(file, mode)

    def hash_data(data=b""):
        assert threading.get_ident() != caller
        return hashlib.sha256(data)

    def issue_link(request):
        assert threading.get_ident() == caller
        path.write_bytes(b"replaced during link acquisition")
        return httpx.Response(200, json=LINK)

    monkeypatch.setattr(uploads, "open", open_path, raising=False)
    monkeypatch.setattr(uploads, "hashlib", SimpleNamespace(sha256=hash_data))
    monkeypatch.setattr(uploads, "_HASH_BLOCK_BYTES", 5)  # Exercise the final partial block.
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


@pytest.mark.parametrize("stall", ["open", "read", "checksum", "block"])
def test_cancelling_path_preparation_never_requests_a_link(tmp_path, monkeypatch, stall):
    path = tmp_path / "small"
    path.write_bytes(DATA)
    api = Recorder()
    release = threading.Event()
    opened = []
    reads = []
    hashed = []

    async def run():
        loop = asyncio.get_running_loop()
        started = asyncio.Event()

        def pause():
            loop.call_soon_threadsafe(started.set)
            assert release.wait(timeout=5)

        def track_open(name, mode):
            handle = open(name, mode)
            opened.append(handle)
            if stall == "open":
                pause()
            read = handle.read

            def track_read(size=-1):
                reads.append(size)
                if stall == "read":
                    pause()
                return read(size)

            handle.read = track_read
            return handle

        def track_hash(data=b""):
            digest = hashlib.sha256()

            def update(chunk):
                hashed.append(bytes(chunk))
                if stall in ("checksum", "block") and len(hashed) == 1:
                    pause()
                digest.update(chunk)

            if data:
                update(data)
            return SimpleNamespace(update=update, digest=digest.digest)

        monkeypatch.setattr(uploads, "open", track_open, raising=False)
        monkeypatch.setattr(uploads, "hashlib", SimpleNamespace(sha256=track_hash))
        if stall == "block":
            monkeypatch.setattr(uploads, "_HASH_BLOCK_BYTES", 5)
        task = asyncio.create_task(async_client(api, workspace_id=WS).upload_file("b", "object", str(path)))
        try:
            await asyncio.wait_for(started.wait(), timeout=5)
            task.cancel()
            await asyncio.wait({task}, timeout=2)
            assert task.cancelled()
        finally:
            release.set()

    asyncio.run(run())  # Also joins the default executor.
    assert len(opened) == 1 and opened[0].closed
    assert reads == ([] if stall == "open" else [len(DATA) + 1])
    assert hashed == {"checksum": [DATA], "block": [DATA[:5]]}.get(stall, [])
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


@pytest.mark.parametrize("asynchronous", [False, True])
def test_signed_put_does_not_inherit_api_credentials(asynchronous):
    class ClientAuth(httpx.Auth):
        def auth_flow(self, request):
            request.headers.setdefault("Authorization", "Bearer client-auth")
            yield request

    signed_url = LINK["url"] + "?X-Amz-Signature=synthetic"
    headers = {**LINK["headers"], "Content-Type": "text/plain", "x-amz-meta-key": "signed"}
    # Following a 307 would replay the file and merge the client's cookies again.
    redirect = (307, "redirect", {"Location": "https://other.example.test/object"})
    api = Recorder((200, {**LINK, "url": signed_url, "headers": headers}), redirect, (200, ""))
    options = dict(
        auth=ClientAuth(),
        follow_redirects=True,
        headers={"Authorization": "Bearer client-default", "X-Api-Key": "api-only"},
        cookies={"session": "api-only"},
        params={"api_key": "api-only"},
        transport=httpx.MockTransport(api),
    )
    sdk_options = dict(token="synthetic", base_url=BASE, workspace_id=WS)

    async def run():
        async with httpx.AsyncClient(**options) as http:
            await AsyncIbee(httpx_client=http, **sdk_options).upload_file("b", "object", DATA)

    with pytest.raises(ApiError) as error:
        if asynchronous:
            asyncio.run(run())
        else:
            with httpx.Client(**options) as http:
                Ibee(httpx_client=http, **sdk_options).upload_file("b", "object", DATA)

    assert (error.value.status_code, error.value.body) == (307, "redirect")
    post, put = api.requests
    assert post.headers["authorization"] == "Bearer synthetic"
    assert post.headers["x-api-key"] == "api-only" and "session=api-only" in post.headers["cookie"]
    assert post.url.params["api_key"] == "api-only"
    assert (put.method, str(put.url), put.content) == ("PUT", signed_url, DATA)
    assert not {"authorization", "cookie", "x-api-key"}.intersection(put.headers)
    assert all(put.headers[key] == value for key, value in headers.items())


def test_growing_path_never_uploads_a_truncated_prefix(tmp_path, monkeypatch):
    path = tmp_path / "growing"
    api = Recorder((200, LINK), (200, ""))
    sdk = async_client(api, workspace_id=WS)
    monkeypatch.setattr(uploads, "_MAX_LINK_BYTES", len(DATA))

    def growing_open(name, mode):
        handle = open(name, mode)
        read = handle.read

        def grow_then_read(size):
            if not handle.tell():
                path.write_bytes(payload)
            return read(size)

        handle.read = grow_then_read
        return handle

    monkeypatch.setattr(uploads, "open", growing_open, raising=False)
    path.write_bytes(b"")
    payload = DATA
    asyncio.run(sdk.upload_file("b", "object", path))
    assert api.requests[1].content == DATA

    path.write_bytes(b"")
    payload = DATA + b"!"
    with pytest.raises(OSError, match="grew"):
        asyncio.run(sdk.upload_file("b", "object", path))
    assert len(api.requests) == 2


@pytest.mark.skipif(sys.implementation.name != "cpython", reason="checks immediate release by reference counting")
def test_completed_put_does_not_retain_the_payload_until_cyclic_gc(tmp_path):
    path = tmp_path / "source"
    path.write_bytes(DATA)
    requests = []

    def serve(request):
        if request.method == "POST":
            return httpx.Response(200, json=LINK)
        requests.append(weakref.ref(request))
        return httpx.Response(200, headers={"ETag": "done"})

    async def run():
        sdk = async_client(serve, workspace_id=WS)
        for _ in range(3):
            result = await sdk.upload_file("b", "object", path)
            assert result.etag == "done"
            assert requests[-1]() is None

    enabled = gc.isenabled()
    try:
        gc.disable()
        asyncio.run(run())
    finally:
        if enabled:
            gc.enable()
