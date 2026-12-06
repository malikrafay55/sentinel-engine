"""Optional private HTTPS access through a local authenticating proxy."""
import asyncio
import json

import aiohttp
import pytest
from aiohttp.test_utils import TestServer

from sentinel.integrations import seed_defaults
from sentinel.models import utc_ms
from sentinel.web import PrivateAccess, create_app
from test_paper import store  # noqa: F401

ORIGIN = "https://desk.example.test"
ACCESS = PrivateAccess(ORIGIN, frozenset({"owner@example.com"}))
HOST = {"Host": "desk.example.test"}


def proxied(identity=None, **extra):
    headers = dict(HOST, **extra)
    if identity:
        headers["Tailscale-User-Login"] = identity
    return headers


def test_settings_come_from_environment_and_are_validated():
    assert PrivateAccess.from_env({}) is None
    access = PrivateAccess.from_env({"SENTINEL_PRIVATE_ORIGIN": "https://Desk.Example.ts.net",
                                     "SENTINEL_PRIVATE_OWNER": "Owner@Example.com, second@example.com"})
    assert (access.origin, access.host, access.owners, access.identity_header) == (
        "https://desk.example.ts.net", "desk.example.ts.net", frozenset({"owner@example.com", "second@example.com"}),
        "Tailscale-User-Login")
    custom = PrivateAccess.from_env({"SENTINEL_PRIVATE_ORIGIN": "https://desk.example.test:8443",
                                     "SENTINEL_PRIVATE_OWNER": "a@b.c", "SENTINEL_PRIVATE_IDENTITY_HEADER": "X-Auth-Request-Email"})
    assert (custom.host, custom.identity_header) == ("desk.example.test:8443", "X-Auth-Request-Email")
    for bad in ({"SENTINEL_PRIVATE_ORIGIN": ORIGIN}, {"SENTINEL_PRIVATE_OWNER": "a@b.c"},
                {"SENTINEL_PRIVATE_ORIGIN": "http://desk.example.test", "SENTINEL_PRIVATE_OWNER": "a@b.c"},
                {"SENTINEL_PRIVATE_ORIGIN": "https://desk.example.test/path", "SENTINEL_PRIVATE_OWNER": "a@b.c"},
                {"SENTINEL_PRIVATE_ORIGIN": "https://127.0.0.1", "SENTINEL_PRIVATE_OWNER": "a@b.c"},
                {"SENTINEL_PRIVATE_ORIGIN": "https://localhost:8443", "SENTINEL_PRIVATE_OWNER": "a@b.c"}):
        with pytest.raises(ValueError):
            PrivateAccess.from_env(bad)


def test_owner_reads_and_writes_others_are_denied(store):
    seed_defaults(store.db, {}, utc_ms())
    store.db.commit()

    async def scenario():
        app = create_app(store.db_path, private_access=ACCESS, poll_sec=0.05, heartbeat_sec=0.2)
        async with TestServer(app) as server, aiohttp.ClientSession() as session:
            url = server.make_url
            for path in ("/", "/api/snapshot", "/app.js"):
                async with session.get(url(path), headers=proxied()) as r:
                    assert r.status == 401, path
                async with session.get(url(path), headers=proxied("intruder@example.com")) as r:
                    assert r.status == 403, path
                async with session.get(url(path), headers=proxied("Owner@Example.com")) as r:
                    assert r.status == 200, path
            async with session.get(url("/api/stream"), headers=proxied("owner@example.com")) as r:
                assert r.status == 200 and r.content_type == "text/event-stream"
                lines = [await asyncio.wait_for(r.content.readline(), 5) for _ in range(2)]
                assert b"event: snapshot\n" in lines
            write = {"Origin": ORIGIN, "X-Sentinel-Action": "1", "Content-Type": "application/json"}
            body = json.dumps({"execution_mode": "PAUSED"})
            async with session.post(url("/api/settings/mode"), data=body, headers=proxied("owner@example.com", **write)) as r:
                assert r.status == 200 and (await r.json())["execution_mode"] == "PAUSED"
            for origin in ("https://evil.example", "http://desk.example.test", str(server.make_url("/").origin())):
                async with session.post(url("/api/settings/mode"), data=body,
                                        headers=proxied("owner@example.com", **{**write, "Origin": origin})) as r:
                    assert r.status == 403, origin
            async with session.post(url("/api/settings/mode"), data=body, headers=proxied("intruder@example.com", **write)) as r:
                assert r.status == 403
            async with session.post(url("/api/settings/mode"), data=body, headers=proxied(None, **write)) as r:
                assert r.status == 401
            # Loopback access is unchanged and ignores the private identity header.
            loop = {"Origin": str(server.make_url("/").origin()), "X-Sentinel-Action": "1", "Content-Type": "application/json"}
            async with session.post(url("/api/settings/mode"), data=json.dumps({"execution_mode": "MANUAL"}), headers=loop) as r:
                assert r.status == 200
            async with session.post(url("/api/settings/mode"), data=body, headers={
                    "Host": "other.example.test", "Tailscale-User-Login": "owner@example.com", **write}) as r:
                assert r.status == 403
    asyncio.run(scenario())


def test_private_hostname_is_refused_when_access_is_off(store):
    async def scenario():
        async with TestServer(create_app(store.db_path)) as server, aiohttp.ClientSession() as session:
            write = {"Origin": ORIGIN, "X-Sentinel-Action": "1", "Content-Type": "application/json"}
            async with session.post(server.make_url("/api/settings/mode"), data=json.dumps({"execution_mode": "PAUSED"}),
                                    headers=proxied("owner@example.com", **write)) as r:
                assert r.status == 403
    asyncio.run(scenario())
