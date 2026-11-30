"""Exercise the feed over Home Assistant's authenticated HTTP server."""

import asyncio
from unittest.mock import patch

from pytest_homeassistant_custom_component.common import MockConfigEntry
from test_report_feed import report

from custom_components.registros_camaras.const import DEFAULT_CENTRE, DOMAIN
from custom_components.registros_camaras.report_feed import ReportFeed


async def test_authenticated_page_and_ack_survive_integration_reload(
    hass, entry, client, hass_client
):
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    await entry.runtime_data.updates.feed.append([report(1000), report(1000, 1)])
    http = await hass_client()
    base = f"/api/registros_camaras/monitor/{DEFAULT_CENTRE}"
    response = await http.post(
        base + "/reserve", json={"requestId": "run", "after": None, "limit": 1000}
    )
    assert response.status == 200
    assert response.headers["Cache-Control"] == "no-store"
    page = await response.json()
    assert page["count"] == 2
    assert await hass.config_entries.async_reload(entry.entry_id)
    await hass.async_block_till_done()
    response = await http.post(base + "/read", json={"pageId": page["id"]})
    assert response.status == 200
    assert (await response.json())["reports"] == [report(1000), report(1000, 1)]
    for _ in range(2):
        response = await http.post(
            base + "/ack", json={"pageId": page["id"], "through": page["through"]}
        )
        assert response.status == 200
        assert (await response.json())["acknowledged"]
    response = await http.post(
        base + "/history",
        json={
            "assignmentId": "sensor-1",
            "through": page["through"],
            "from": 0,
            "until": 2000,
            "after": None,
            "limit": 1000,
        },
    )
    assert response.status == 200
    assert (await response.json())["reports"] == [report(1000), report(1000, 1)]
    assert await hass.config_entries.async_unload(entry.entry_id)
    response = await http.post(base + "/read", json={"pageId": page["id"]})
    assert response.status == 503


async def test_feed_rejects_unauthenticated_requests(hass, entry, client, hass_client_no_auth):
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    http = await hass_client_no_auth()
    response = await http.post(
        f"/api/registros_camaras/monitor/{DEFAULT_CENTRE}/reserve",
        json={"requestId": "run", "after": None, "limit": 1000},
    )
    assert response.status == 401
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_http_ack_inflight_during_native_reload_preserves_capture(
    hass, entry, client, hass_client
):
    assert await hass.config_entries.async_setup(entry.entry_id)
    feed = entry.runtime_data.updates.feed
    await feed.append([report(1000)])
    page = await feed.reserve("run", None, 1000)
    http = await hass_client()
    base = f"/api/registros_camaras/monitor/{DEFAULT_CENTRE}"
    entered, release, replacing = asyncio.Event(), asyncio.Event(), asyncio.Event()
    save, initialize = feed.save, ReportFeed.initialize

    async def delayed(suffix, data):
        if suffix == "":
            entered.set()
            await release.wait()
        await save(suffix, data)

    async def opening(replacement):
        replacing.set()
        await initialize(replacement)

    with (
        patch.object(feed, "save", side_effect=delayed),
        patch.object(ReportFeed, "initialize", autospec=True, side_effect=opening),
    ):
        ack = asyncio.ensure_future(
            http.post(base + "/ack", json={"pageId": page["id"], "through": page["through"]})
        )
        await asyncio.wait_for(entered.wait(), 5)
        reload = asyncio.create_task(hass.config_entries.async_reload(entry.entry_id))
        await asyncio.wait_for(replacing.wait(), 5)
        assert not reload.done()
        release.set()
        assert (await ack).status == 200
        assert await reload
    replacement = entry.runtime_data.updates.feed
    await replacement.append([report(2000)])
    assert (await replacement.index())["count"] == 2
    response = await http.post(base + "/read", json={"pageId": page["id"]})
    assert (await response.json())["reports"] == [report(1000)]
    next_page = await replacement.reserve("next", page["through"], 1000)
    assert (await replacement.read(next_page["id"]))["reports"] == [report(2000)]
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_ambiguous_centre_never_switches_feed_when_one_entry_unloads(
    hass, entry, client, hass_client
):
    assert await hass.config_entries.async_setup(entry.entry_id)
    other = MockConfigEntry(
        domain=DOMAIN,
        version=2,
        unique_id="other-server",
        data={**entry.data, "url": "https://other.example"},
    )
    other.add_to_hass(hass)
    assert await hass.config_entries.async_setup(other.entry_id)
    http = await hass_client()
    base = f"/api/registros_camaras/monitor/{DEFAULT_CENTRE}"
    for unload in (False, True):
        if unload:
            assert await hass.config_entries.async_unload(other.entry_id)
        response = await http.post(
            base + "/reserve", json={"requestId": "run", "after": None, "limit": 1000}
        )
        assert response.status == 503
    assert await hass.config_entries.async_unload(entry.entry_id)
