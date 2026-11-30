"""Run the source contract harness over HTTP and real HA native storage."""

import asyncio
import json
from pathlib import Path
import sys

from aiohttp import web
import pytest
from test_updates import manifest


@pytest.mark.parametrize("valid", [True, False])
async def test_cross_monitor_script(aiohttp_client, socket_enabled, valid):
    async def stream(request):
        assert request.headers["Authorization"] == "Bearer private-fixture-key"
        assert request.headers["X-Cross-Check"] == "forwarded"
        return web.json_response(manifest() if valid else {"private": "secret-response"})

    app = web.Application()
    app.router.add_get("/api/environment/streams/centre", stream)
    http = await aiohttp_client(app)
    config = {
        "url": str(http.make_url("/")),
        "centreId": "centre",
        "headers": {"Authorization": "Bearer private-fixture-key", "X-Cross-Check": "forwarded"},
    }
    script = Path(__file__).resolve().parents[1] / "scripts/check-monitor-source.py"
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        str(script),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(
            process.communicate(json.dumps(config).encode()), 30
        )
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    assert b"private-fixture-key" not in stdout + stderr
    assert b"secret-response" not in stdout + stderr
    if valid:
        assert process.returncode == 0, stderr.decode()
        assert json.loads(stdout) == {
            "ok": True,
            "reports": 3,
            "ackDurableAfterRestart": True,
            "historyRetained": True,
        }
    else:
        assert process.returncode == 1
        assert stdout == b""
        assert json.loads(stderr) == {"ok": False, "error": "IncompatibleApi"}
