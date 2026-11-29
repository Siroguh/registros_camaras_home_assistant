"""Exercise the feed over Home Assistant's authenticated HTTP server."""

from test_report_feed import report

from custom_components.registros_camaras.const import DEFAULT_CENTRE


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
