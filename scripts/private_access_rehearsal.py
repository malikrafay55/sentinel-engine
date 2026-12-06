"""Rehearse the private HTTPS access path on a disposable instance.

usage: python scripts/private_access_rehearsal.py

Builds a throwaway database, starts the desk on loopback with private access on, and puts a
small TLS-terminating proxy in front of it that behaves like Tailscale Serve: it authenticates
the caller (here with test bearer tokens), removes any identity header the client sent, sets
Tailscale-User-Login to the signed-in account and keeps the original Host header.

Checks over HTTPS: owner access, denial for an unauthenticated caller, a different account and
a forged identity header, live snapshot delivery over the event stream, and a same-origin write
that lands in the disposable database while a cross-origin write is refused. Uses openssl to
make a throwaway certificate. Nothing here touches a real database, hostname or account.
"""
import asyncio
import json
import socket
import sqlite3
import ssl
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import aiohttp  # noqa: E402
from aiohttp import web  # noqa: E402

from sentinel.integrations import seed_defaults  # noqa: E402
from sentinel.storage import open_db  # noqa: E402
from sentinel.web import PrivateAccess, create_app  # noqa: E402

NAME = "desk.example.test"
OWNER, OTHER = "owner@example.com", "other@example.com"
TOKENS = {"owner-token": OWNER, "other-token": OTHER}
IDENTITY = "Tailscale-User-Login"
SESSION = web.AppKey("session", aiohttp.ClientSession)
HOP = {"connection", "keep-alive", "transfer-encoding", "upgrade", "proxy-connection", "te", "trailer", "content-length"}


def free_port():
    with closing(socket.socket()) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def make_certificate(work):
    cert, key = work / "cert.pem", work / "key.pem"
    subprocess.run(["openssl", "req", "-x509", "-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1",
                    "-nodes", "-days", "1", "-subj", f"/CN={NAME}", "-addext", f"subjectAltName=DNS:{NAME}",
                    "-keyout", str(key), "-out", str(cert)], check=True, capture_output=True)
    return cert, key


def proxy_app(upstream):
    async def forward(request):
        headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP and k.lower() != IDENTITY.lower()
                   and k.lower() != "authorization"}
        token = request.headers.get("Authorization", "").removeprefix("Bearer ").strip()
        if token in TOKENS:
            headers[IDENTITY] = TOKENS[token]
        session = request.app[SESSION]
        async with session.request(request.method, upstream + request.rel_url.path_qs, headers=headers,
                                   data=await request.read() or None, allow_redirects=False) as up:
            response = web.StreamResponse(status=up.status, headers={
                k: v for k, v in up.headers.items() if k.lower() not in HOP})
            await response.prepare(request)
            try:
                async for chunk in up.content.iter_any():
                    await response.write(chunk)
                await response.write_eof()
            except (ConnectionResetError, aiohttp.ClientConnectionResetError):
                pass  # the client closed the event stream
            return response

    async def lifecycle(app):
        app[SESSION] = aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=None))
        yield
        await app[SESSION].close()

    app = web.Application()
    app.cleanup_ctx.append(lifecycle)
    app.router.add_route("*", "/{tail:.*}", forward)
    return app


async def rehearse(work):
    checks = []

    def check(name, ok, detail=""):
        checks.append((name, bool(ok)))
        print(("PASS " if ok else "FAIL ") + name + (f"  {detail}" if detail else ""), flush=True)

    db_path = work / "rehearsal.db"
    with closing(open_db(db_path)) as db:
        seed_defaults(db, {}, 1_780_000_000_000)
        db.commit()
    cert, key = make_certificate(work)
    app_port, proxy_port = free_port(), free_port()
    origin = f"https://{NAME}:{proxy_port}"
    access = PrivateAccess(origin, frozenset({OWNER}))
    runners = []
    for application, port, context in (
            (create_app(db_path, private_access=access, poll_sec=0.2, heartbeat_sec=1), app_port, None),
            (proxy_app(f"http://127.0.0.1:{app_port}"), proxy_port, "tls")):
        runner = web.AppRunner(application)
        await runner.setup()
        tls = None
        if context:
            tls = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
            tls.load_cert_chain(cert, key)
        await web.TCPSite(runner, "127.0.0.1", port, ssl_context=tls).start()
        runners.append(runner)
    client_tls = ssl.create_default_context(cafile=str(cert))
    base = f"https://127.0.0.1:{proxy_port}"
    host = {"Host": f"{NAME}:{proxy_port}"}

    def headers(token=None, **extra):
        out = dict(host, **extra)
        if token:
            out["Authorization"] = "Bearer " + token
        return out

    try:
        async with aiohttp.ClientSession() as session:
            async def get(path, **kw):
                async with session.get(base + path, ssl=client_tls, server_hostname=NAME, **kw) as r:
                    return r.status, await r.read()

            status, body = await get("/", headers=headers("owner-token"))
            check("owner loads the desk over HTTPS", status == 200 and b"Sentinel" in body, str(status))
            status, body = await get("/api/snapshot", headers=headers("owner-token"))
            check("owner reads the snapshot", status == 200 and json.loads(body)["settings"]["execution_mode"] == "MANUAL")
            for name, token, extra, expected in (
                    ("unauthenticated caller denied", None, {}, 401),
                    ("different account denied", "other-token", {}, 403),
                    ("forged identity header is stripped and denied", None, {IDENTITY: OWNER}, 401)):
                status, _ = await get("/api/snapshot", headers=headers(token, **extra))
                check(name, status == expected, str(status))
            async with session.get(base + "/api/stream", ssl=client_tls, server_hostname=NAME,
                                   headers=headers("owner-token")) as r:
                lines = []
                while b"event: snapshot\n" not in lines and len(lines) < 6:
                    lines.append(await asyncio.wait_for(r.content.readline(), 10))
                data = await asyncio.wait_for(r.content.readline(), 10)
                check("live snapshot arrives over the event stream",
                      r.status == 200 and data.startswith(b"data: ") and b"server_ts_ms" in data)
            write = {"Origin": origin, "X-Sentinel-Action": "1", "Content-Type": "application/json"}
            payload = json.dumps({"execution_mode": "PAUSED"})
            async with session.post(base + "/api/settings/mode", data=payload, ssl=client_tls, server_hostname=NAME,
                                    headers=headers("owner-token", **write)) as r:
                ok = r.status == 200
            with closing(sqlite3.connect(db_path)) as db:
                saved = json.loads(db.execute("SELECT value_json FROM runtime_settings WHERE key='execution_mode'").fetchone()[0])
            check("same-origin write saved to the disposable database", ok and saved == "PAUSED", saved)
            async with session.post(base + "/api/settings/mode", data=json.dumps({"execution_mode": "MANUAL"}),
                                    ssl=client_tls, server_hostname=NAME,
                                    headers=headers("owner-token", **{**write, "Origin": "https://evil.example"})) as r:
                check("cross-origin write refused", r.status == 403, str(r.status))
            async with session.post(base + "/api/settings/mode", data=payload, ssl=client_tls, server_hostname=NAME,
                                    headers=headers("other-token", **write)) as r:
                check("different account cannot write", r.status == 403, str(r.status))
    finally:
        for runner in reversed(runners):
            await runner.cleanup()
    return checks


def main():
    with tempfile.TemporaryDirectory(prefix="sentinel-private-") as tmp:
        checks = asyncio.run(rehearse(Path(tmp)))
    failed = [name for name, ok in checks if not ok]
    print(f"private access: {len(checks) - len(failed)}/{len(checks)} checks passed")
    raise SystemExit(1 if failed else 0)


if __name__ == "__main__":
    main()
