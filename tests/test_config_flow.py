"""Current configuration entries and native Better Auth credentials."""

from hashlib import sha256
from unittest.mock import patch

import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

from custom_components.registros_camaras.api import (
    AuthenticationError,
    CannotConnect,
    IncompatibleApi,
)
from custom_components.registros_camaras.const import DEFAULT_CENTRE, DOMAIN
from homeassistant import config_entries
from homeassistant.data_entry_flow import FlowResultType

DATA = {"url": "https://registros.example/", "api_key": "native-key", "centre_id": DEFAULT_CENTRE}


async def test_user_and_duplicate(hass, client):
    with patch("custom_components.registros_camaras.async_setup_entry", return_value=True):
        result = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})
        assert result["type"] is FlowResultType.FORM
        result = await hass.config_entries.flow.async_configure(result["flow_id"], DATA)
        assert result["type"] is FlowResultType.CREATE_ENTRY
        assert result["data"]["api_key"] == "native-key"
        assert result["data"]["url"] == "https://registros.example"
        await hass.async_block_till_done()
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "user"}, data=DATA
        )
        assert result["type"] is FlowResultType.ABORT
        assert result["reason"] == "already_configured"


@pytest.mark.parametrize(
    ("error", "code"),
    [
        (AuthenticationError(), "invalid_auth"),
        (CannotConnect(), "cannot_connect"),
        (IncompatibleApi(), "incompatible_api"),
    ],
)
async def test_flow_errors(hass, client, error, code):
    client.side_effect = error
    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": "user"}, data=DATA
    )
    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": code}


async def test_server_without_sensor_stream_is_rejected_during_configuration(
    hass, client, stream_manifest
):
    stream_manifest.side_effect = IncompatibleApi("Sensor stream unavailable")
    result = await hass.config_entries.flow.async_init(
        DOMAIN, context={"source": "user"}, data=DATA
    )
    assert result["type"] is FlowResultType.FORM
    assert result["errors"] == {"base": "incompatible_api"}


async def test_unsupported_config_entry_is_not_adopted(hass, client):
    entry = MockConfigEntry(
        domain=DOMAIN,
        version=1,
        unique_id="unsupported-entry",
        data={"url": "https://registros.example", "api_key": "test-key"},
    )
    entry.add_to_hass(hass)
    original = dict(entry.data)
    assert not await hass.config_entries.async_setup(entry.entry_id)
    assert entry.state is config_entries.ConfigEntryState.MIGRATION_ERROR
    assert entry.version == 1 and entry.data == original
    client.assert_not_called()


async def test_reauth_replaces_current_credentials_and_drops_unknown_settings(hass, entry, client):
    hass.config_entries.async_update_entry(entry, data={**entry.data, "unused_setting": "discard"})
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": config_entries.SOURCE_REAUTH, "entry_id": entry.entry_id},
        data=entry.data,
    )
    assert {key.schema for key in result["data_schema"].schema} == {"api_key"}
    with patch("custom_components.registros_camaras.async_setup_entry", return_value=True):
        result = await hass.config_entries.flow.async_configure(
            result["flow_id"], {"api_key": "  new-native-key  "}
        )
        assert result["type"] is FlowResultType.ABORT
        assert result["reason"] == "reauth_successful"
        assert entry.data == {
            "url": "https://registros.example",
            "api_key": "new-native-key",
            "centre_id": DEFAULT_CENTRE,
        }
        assert (
            entry.unique_id
            == sha256(f"https://registros.example|{DEFAULT_CENTRE}".encode()).hexdigest()
        )
        await hass.async_block_till_done()


async def test_reconfigure_preserves_key_and_replaces_data(hass, entry, client):
    hass.config_entries.async_update_entry(entry, data={**entry.data, "unused_setting": "discard"})
    with patch("custom_components.registros_camaras.async_setup_entry", return_value=True):
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": "reconfigure", "entry_id": entry.entry_id},
            data={"url": "https://new.example/", "api_key": "  "},
        )
        assert result["reason"] == "reconfigure_successful"
        assert entry.data == {
            "url": "https://new.example",
            "api_key": "test-key",
            "centre_id": DEFAULT_CENTRE,
        }
        await hass.async_block_till_done()


async def test_reconfigure_moves_identity_and_rejects_duplicate_destination(hass, client):
    with (
        patch("custom_components.registros_camaras.async_setup_entry", return_value=True),
        patch("custom_components.registros_camaras.async_unload_entry", return_value=True),
    ):
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "user"}, data=DATA
        )
        entry = result["result"]
        await hass.async_block_till_done()
        changed = {**DATA, "url": "https://other.example"}
        result = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "reconfigure", "entry_id": entry.entry_id}, data=changed
        )
        assert result["reason"] == "reconfigure_successful"
        await hass.async_block_till_done()
        duplicate = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "user"}, data=changed
        )
        assert duplicate["reason"] == "already_configured"
        released = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "user"}, data=DATA
        )
        assert released["reason"] == "already_configured"
        await hass.async_block_till_done()
        blocked = await hass.config_entries.flow.async_init(
            DOMAIN, context={"source": "reconfigure", "entry_id": entry.entry_id}, data=DATA
        )
        assert blocked["reason"] == "reconfigure_successful"
        assert entry.data["url"] == DATA["url"].rstrip("/")
        await hass.async_block_till_done()


async def test_source_archive_cannot_follow_reconfigured_destination(
    hass, entry, client, stream_manifest
):
    from custom_components.registros_camaras.report_feed import ReportFeed

    hass.config.external_url = "https://home.example"
    stream_manifest.return_value["assignments"] = [
        {
            "id": "a",
            "source": "https://home.example",
            "entityId": "sensor.input",
            "locationId": "cam-1",
            "metric": "temperature",
            "position": 1,
            "startsAt": 0,
            "endsAt": None,
            "historyFrom": 0,
        }
    ]
    with patch("custom_components.registros_camaras.updates.Updates.recover", return_value=False):
        assert await hass.config_entries.async_setup(entry.entry_id)
        hass.states.async_set("sensor.input", "20", {"unit_of_measurement": "°C"})
        await hass.async_block_till_done()
        await entry.runtime_data.updates.stop()
        original = await entry.runtime_data.updates.feed.reserve("test", None, 1000)
        assert original["count"] == 1
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": "reconfigure", "entry_id": entry.entry_id},
            data={**DATA, "url": "https://other.example"},
        )
        assert result["reason"] == "destination_bound"
        await hass.async_block_till_done()
        assert entry.state is config_entries.ConfigEntryState.LOADED
        assert entry.data["url"] == DATA["url"].rstrip("/")
        retained = ReportFeed(hass, entry.entry_id)
        await retained.initialize()
        assert await retained.reserve("test", None, 1000) == original
        result = await hass.config_entries.flow.async_init(
            DOMAIN,
            context={"source": "reconfigure", "entry_id": entry.entry_id},
            data={**DATA, "api_key": "rotated-key"},
        )
        assert result["reason"] == "reconfigure_successful"
        await hass.async_block_till_done()
        assert entry.state is config_entries.ConfigEntryState.LOADED
        assert await entry.runtime_data.updates.feed.reserve("test", None, 1000) == original
        assert await hass.config_entries.async_unload(entry.entry_id)


@pytest.mark.parametrize("acknowledged", [False, True])
async def test_empty_delivery_rejects_destination_change_and_remains_usable(
    hass, entry, client, acknowledged
):
    assert await hass.config_entries.async_setup(entry.entry_id)
    source = entry.runtime_data.updates.source
    await source.advance("assignment", 123)
    old_destination = source.data["destination"]
    feed = entry.runtime_data.updates.feed
    page = await feed.reserve("first", None, 1000)
    if acknowledged:
        await feed.acknowledge(page["id"], page["through"])
    client.reset_mock()
    result = await hass.config_entries.flow.async_init(
        DOMAIN,
        context={"source": "reconfigure", "entry_id": entry.entry_id},
        data={"url": "https://new.example", "api_key": ""},
    )
    assert result["reason"] == "destination_bound"
    client.assert_not_called()
    await hass.async_block_till_done()
    assert entry.state is config_entries.ConfigEntryState.LOADED
    source = entry.runtime_data.updates.source
    assert source.data["destination"] == old_destination
    assert source.data["cursors"] == {"assignment": 123}
    assert await feed.reserve("first", None, 1000) == page
    await feed.acknowledge(page["id"], page["through"])
    assert (await feed.reserve("next", page["through"], 1000))["count"] == 0
    assert await hass.config_entries.async_unload(entry.entry_id)
