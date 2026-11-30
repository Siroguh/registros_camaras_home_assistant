"""Check a Worker's mapping contract against the native HA source; JSON on stdin."""

import asyncio
from contextlib import suppress
import json
import logging
from pathlib import Path
import sys
from tempfile import TemporaryDirectory

import aiohttp

from homeassistant.core import HomeAssistant

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from custom_components.registros_camaras.api import RegistrosClient  # noqa: E402
from custom_components.registros_camaras.report_feed import ReportFeed  # noqa: E402


def require(value: bool) -> None:
    if not value:
        raise AssertionError("Source contract check failed")


async def check(config: dict) -> dict:
    headers = {key.lower(): value for key, value in config["headers"].items()}
    require(headers["authorization"].startswith("Bearer "))
    token = headers["authorization"][len("Bearer ") :]
    temp_root = "/tmp/opencode" if Path("/tmp/opencode").is_dir() else None
    with TemporaryDirectory(prefix="ha-source-cross-", dir=temp_root) as directory:
        hass = HomeAssistant(directory)
        try:
            async with aiohttp.ClientSession(headers=headers) as session:
                client = RegistrosClient(session, config["url"], token, config["centreId"])
                manifest = await client.sensor_stream()
            assignment = next(a for a in manifest["assignments"] if a["endsAt"] is None)
            base = {
                "assignmentId": assignment["id"],
                "metric": assignment["metric"],
                "value": 20,
                "status": "valid",
            }
            rows = [
                {**base, "sourceEventId": f"fixture-{n}", "observedAt": at}
                for n, at in enumerate((2000, 2000, 1000))
            ]
            feed = ReportFeed(hass, "contract")
            await feed.append(rows[:2])
            first = await feed.reserve("first", None, 1000)
            await feed.append(rows[2:])
            restored = ReportFeed(hass, "contract")
            await restored.initialize()
            require(await restored.reserve("first", None, 1000) == first)
            require((await restored.read(first["id"]))["reports"] == rows[:2])
            await restored.acknowledge(first["id"], first["through"])
            second = await restored.reserve("second", first["through"], 1000)
            require((await restored.read(second["id"]))["reports"] == rows[2:])
            await restored.acknowledge(second["id"], second["through"])
            restarted = ReportFeed(hass, "contract")
            await restarted.initialize()
            require((await restarted.acknowledge(second["id"], second["through"]))["acknowledged"])
            history = await restarted.history(
                assignment["id"], second["through"], 0, 3000, None, 1000
            )
            require(history["reports"] == [rows[2], *rows[:2]])
            return {
                "ok": True,
                "reports": 3,
                "ackDurableAfterRestart": True,
                "historyRetained": True,
            }
        finally:
            await hass.async_stop(force=True)


if __name__ == "__main__":
    logging.disable(logging.CRITICAL)
    try:
        result = asyncio.run(check(json.load(sys.stdin)))
    except Exception as err:
        with suppress(OSError):
            print(json.dumps({"ok": False, "error": type(err).__name__}), file=sys.stderr)
        sys.exit(1)
    print(json.dumps(result))
