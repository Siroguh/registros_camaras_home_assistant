"""The HA source feed keeps delivery order independent of observation time."""

import asyncio
from datetime import UTC, datetime
from unittest.mock import patch

import pytest

from custom_components.registros_camaras.report_feed import FeedConflict, ReportFeed
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.storage import Store

_STORE_LOAD = Store._async_load
_STORE_WRITE = Store._async_write_data
_STORE_REMOVE = Store.async_remove


@pytest.fixture
def real_feed_storage(hass, tmp_path):
    hass.config.config_dir = str(tmp_path)
    with (
        patch.object(Store, "_async_load", _STORE_LOAD),
        patch.object(Store, "_async_write_data", _STORE_WRITE),
        patch.object(Store, "async_remove", _STORE_REMOVE),
    ):
        yield


def report(at: int, occurrence: int = 0, value: float = 12) -> dict:
    instant = datetime.fromtimestamp(at / 1000, UTC)
    identity = instant.isoformat() + ":change:state-hash"
    if occurrence:
        identity += f":occurrence:{occurrence}"
    return {
        "assignmentId": "sensor-1",
        "sourceEventId": identity,
        "observedAt": int(instant.timestamp() * 1000),
        "metric": "temperature",
        "status": "valid",
        "value": value,
    }


async def test_old_recovered_report_has_new_position_and_remains_readable_after_ack(hass):
    feed = ReportFeed(hass, "test")
    await feed.initialize()
    newest = report(1_800_000_000_000)
    await feed.append([newest, report(newest["observedAt"], 1)])
    page = await feed.reserve("run-1", None, 1000)
    assert page["count"] == 2
    await feed.acknowledge(page["id"], page["through"])
    older = report(newest["observedAt"] - 86_400_000)
    restored = ReportFeed(hass, "test")
    await restored.initialize()
    await restored.append([older, newest])
    second = await restored.reserve("run-2", page["through"], 1000)
    assert second["count"] == 1
    assert second["through"]["offset"] == 3
    assert (await restored.read(second["id"]))["reports"] == [older]
    assert (await restored.read(page["id"]))["reports"] == [newest, report(newest["observedAt"], 1)]
    assert await restored.acknowledge(page["id"], page["through"]) == {
        "acknowledged": True,
        "pageId": page["id"],
    }
    assert await restored.reserve("run-2", page["through"], 1000) == second


async def test_reservation_stays_frozen_when_more_reports_arrive(hass):
    feed = ReportFeed(hass, "test")
    await feed.append([report(1000)])
    first = await feed.reserve("run", None, 1000)
    await feed.append([report(2000)])
    assert await feed.reserve("run", None, 1000) == first
    assert (await feed.read(first["id"]))["reports"] == [report(1000)]
    with pytest.raises(FeedConflict):
        await feed.reserve("different-run", None, 1000)
    with pytest.raises(FeedConflict):
        await feed.acknowledge(first["id"], {**first["through"], "offset": 2})


async def test_inflight_ack_serializes_with_replacement_capture(hass, real_feed_storage):
    feed = ReportFeed(hass, "reload")
    await feed.append([report(1000)])
    page = await feed.reserve("first", None, 1000)
    entered, release, capture_started = asyncio.Event(), asyncio.Event(), asyncio.Event()
    save = feed.save

    async def delayed(suffix, data):
        if suffix == "":
            entered.set()
            await release.wait()
        await save(suffix, data)

    async def capture():
        replacement = ReportFeed(hass, "reload")
        capture_started.set()
        await replacement.initialize()
        await replacement.append([report(2000)])
        return replacement

    with patch.object(feed, "save", side_effect=delayed):
        ack = asyncio.create_task(feed.acknowledge(page["id"], page["through"]))
        await asyncio.wait_for(entered.wait(), 5)
        append = asyncio.create_task(capture())
        await asyncio.wait_for(capture_started.wait(), 5)
        assert not append.done()
        release.set()
        await ack
        replacement = await append
    index = await replacement.index()
    assert index["count"] == 2 and index["acknowledged"] == page["through"]
    assert (await replacement.read(page["id"]))["reports"] == [report(1000)]
    next_page = await replacement.reserve("next", page["through"], 1000)
    assert (await replacement.read(next_page["id"]))["reports"] == [report(2000)]


@pytest.mark.parametrize("history_first", [False, True])
async def test_missing_unit_replay_preserves_frozen_first_observation(hass, history_first):
    feed = ReportFeed(hass, "units")
    live = report(1000)
    missing = {**live, "value": None, "status": "invalid"}
    uncertain = frozenset({(live["assignmentId"], live["sourceEventId"])})
    first, second = (missing, live) if history_first else (live, missing)
    await feed.append([first], uncertain_units=uncertain if history_first else frozenset())
    page = await feed.reserve("first", None, 1000)
    await feed.acknowledge(page["id"], page["through"])
    replacement = ReportFeed(hass, "units")
    await replacement.initialize()
    await replacement.append([second], uncertain_units=frozenset() if history_first else uncertain)
    await replacement.append([report(2000)])
    assert (await replacement.read(page["id"]))["reports"] == [first]
    assert (await replacement.index())["count"] == 2


async def test_history_seeks_bounded_blocks_and_keeps_late_reports_and_cutoffs(
    hass, real_feed_storage
):
    feed = ReportFeed(hass, "seek")
    for offset in range(0, 6000, 1000):
        await feed.append([report(index * 1000) for index in range(offset, offset + 1000)])
    index = await feed.index()
    through = {"epoch": index["epoch"], "offset": index["count"]}
    with patch.object(feed, "load_blob", wraps=feed.load_blob) as load:
        first = await feed.history("sensor-1", through, 1_000_000, 6_000_000, None, 1000)
        assert load.call_count == 3
    assert first["seed"] == report(999_000)
    assert first["reports"] == [report(index * 1000) for index in range(1000, 2000)]
    with patch.object(feed, "load_blob", wraps=feed.load_blob) as load:
        second = await feed.history("sensor-1", through, 1_000_000, 6_000_000, first["next"], 1000)
        assert load.call_count == 3
    assert second["reports"] == [report(index * 1000) for index in range(2000, 3000)]
    await feed.append([report(1_500_500)])
    assert await feed.history("sensor-1", through, 1_000_000, 6_000_000, None, 1000) == first
    latest = await feed.history(
        "sensor-1", {**through, "offset": 6001}, 1_000_000, 6_000_000, None, 1000
    )
    assert report(1_500_500) in latest["reports"]
    assert latest["reports"][-1] == report(1_998_000)


async def test_failed_index_write_retries_same_frozen_page(hass):
    feed = ReportFeed(hass, "test")
    await feed.append([report(1000)])
    save = feed.save

    async def fail_index(suffix, data):
        if suffix == "":
            raise HomeAssistantError("injected")
        await save(suffix, data)

    with patch.object(feed, "save", side_effect=fail_index):
        with pytest.raises(HomeAssistantError):
            await feed.reserve("run", None, 1000)
    await feed.append([report(2000)])
    page = await feed.reserve("run", None, 1000)
    assert page["count"] == 1
    assert (await feed.read(page["id"]))["reports"] == [report(1000)]


async def test_ack_failure_and_lost_reply_are_retryable_without_deleting_source(hass):
    feed = ReportFeed(hass, "test")
    await feed.append([report(1000)])
    page = await feed.reserve("run", None, 1000)
    save = feed.save

    async def commit_then_fail(suffix, data):
        await save(suffix, data)
        raise HomeAssistantError("lost response")

    with patch.object(feed, "save", side_effect=commit_then_fail):
        with pytest.raises(HomeAssistantError):
            await feed.acknowledge(page["id"], page["through"])
    restored = ReportFeed(hass, "test")
    await restored.initialize()
    assert (await restored.acknowledge(page["id"], page["through"]))["acknowledged"]
    assert (await restored.read(page["id"]))["reports"] == [report(1000)]
    empty = await restored.reserve("next", page["through"], 1000)
    assert empty["count"] == 0


async def test_failed_append_cannot_advance_identity_index(hass):
    feed = ReportFeed(hass, "test")
    await feed.initialize()
    save = feed.save

    async def fail_index(suffix, data):
        if suffix == "":
            raise HomeAssistantError("injected")
        await save(suffix, data)

    with patch.object(feed, "save", side_effect=fail_index):
        with pytest.raises(HomeAssistantError):
            await feed.append([report(1000)])
    restored = ReportFeed(hass, "test")
    await restored.initialize()
    await restored.append([report(1000)])
    page = await restored.reserve("run", None, 1000)
    assert page["count"] == 1


async def test_conflicting_identity_is_not_a_second_report(hass):
    feed = ReportFeed(hass, "test")
    await feed.append([report(1000)])
    with pytest.raises(FeedConflict):
        await feed.append([report(1000, value=99)])
    with pytest.raises(FeedConflict):
        await feed.append([{**report(1000), "observedAt": 1000 + 86_400_000}])


async def test_page_limit_preserves_every_report_across_blocks(hass):
    feed = ReportFeed(hass, "test")
    await feed.append([report(at) for at in range(1, 1001)])
    await feed.append([report(1001)])
    first = await feed.reserve("one", None, 1000)
    assert first["count"] == 1000 and first["more"]
    assert len((await feed.read(first["id"]))["reports"]) == 1000
    await feed.acknowledge(first["id"], first["through"])
    second = await feed.reserve("two", first["through"], 1000)
    assert (await feed.read(second["id"]))["reports"] == [report(1001)]


async def test_native_shutdown_commits_ram_reports_at_final_write(hass, real_feed_storage):
    from homeassistant.const import EVENT_HOMEASSISTANT_STOP

    feed = ReportFeed(hass, "shutdown")
    await feed.initialize()
    await feed.append([report(1000)])

    async def stopping(_):
        await feed.append([report(2000), report(2000, 1)])

    hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, stopping)
    await hass.async_stop()
    restored = ReportFeed(hass, "shutdown")
    await restored.initialize()
    page = await restored.reserve("run", None, 1000)
    assert (await restored.read(page["id"]))["reports"] == [
        report(1000),
        report(2000),
        report(2000, 1),
    ]
    assert not feed.final_reports


async def test_cancelled_append_and_restart_preserve_all_committed_reports(hass, real_feed_storage):
    feed = ReportFeed(hass, "cancelled")
    await feed.append([report(1000)])
    entered = asyncio.Event()
    release = asyncio.Event()
    original = feed.verified_save

    async def blocked(suffix, value):
        await original(suffix, value)
        if suffix == "":
            entered.set()
            await release.wait()

    with patch.object(feed, "verified_save", side_effect=blocked):
        task = asyncio.create_task(feed.append([report(2000)]))
        await asyncio.wait_for(entered.wait(), 5)
        task.cancel()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
    restored = ReportFeed(hass, "cancelled")
    await restored.initialize()
    await restored.append([report(2000), report(3000)])
    page = await restored.reserve("run", None, 1000)
    assert (await restored.read(page["id"]))["reports"] == [
        report(1000),
        report(2000),
        report(3000),
    ]


async def test_identity_leaves_remain_bounded_even_for_identical_times(hass, real_feed_storage):
    feed = ReportFeed(hass, "split")
    reports = [report(1000, index) for index in range(2001)]
    for offset in range(0, len(reports), 1000):
        await feed.append(reports[offset : offset + 1000])
    restored = ReportFeed(hass, "split")
    await restored.initialize()
    await restored.append(reports[500:1500])
    index = await restored.index()
    assert index["count"] == 2001
    sizes = [len(await restored.load_blob(key)) for key in index["identities"].values()]
    assert sum(sizes) == 2001 and max(sizes) <= 1000
    with pytest.raises(FeedConflict):
        await restored.append([{**reports[1234], "observedAt": 2000}])


async def test_corrupt_index_or_missing_history_cannot_acknowledge_a_complete_page(
    hass, real_feed_storage
):
    feed = ReportFeed(hass, "corrupt")
    await feed.append([report(1000)])
    page = await feed.reserve("run", None, 1000)
    index = await feed.index()
    await feed.store(f".blocks/{index['blocks'][0]['key']}").async_remove()
    with pytest.raises(HomeAssistantError, match="block unavailable"):
        await feed.read(page["id"])
    await feed.save("", {**index, "count": 99})
    with pytest.raises(HomeAssistantError, match="Invalid report feed index"):
        await feed.acknowledge(page["id"], page["through"])


async def test_history_uses_source_order_and_frozen_delivery_cutoff_after_ack(
    hass, real_feed_storage
):
    feed = ReportFeed(hass, "history")
    await feed.append([report(3000), report(1000), report(2000), report(2000, 1), report(4000)])
    page = await feed.reserve("run", None, 1000)
    await feed.acknowledge(page["id"], page["through"])
    first = await feed.history("sensor-1", page["through"], 2000, 4000, None, 2)
    assert first["seed"] == report(1000)
    assert first["reports"] == [report(2000), report(2000, 1)]
    assert first["next"] == {"observedAt": 2000, "sourceEventId": report(2000, 1)["sourceEventId"]}
    await feed.append([report(2500)])
    second = await feed.history("sensor-1", page["through"], 2000, 4000, first["next"], 2)
    assert second["reports"] == [report(3000)]
    assert second["next"] is None and second["seed"] is None
    assert await feed.history("sensor-1", page["through"], 2000, 4000, None, 2) == first
    next_page = await feed.reserve("next", page["through"], 1000)
    revised = await feed.history("sensor-1", next_page["through"], 2000, 4000, None, 1000)
    assert revised["reports"] == [report(2000), report(2000, 1), report(2500), report(3000)]
    assert (await feed.index())["pending"]["page"] == next_page


async def test_history_returns_each_coincident_report_across_pages(hass):
    feed = ReportFeed(hass, "coincident")
    reports = [report(1000, index) for index in range(1001)]
    await feed.append(reports[:1000])
    await feed.append(reports[1000:])
    through = {"epoch": (await feed.index())["epoch"], "offset": 1001}
    first = await feed.history("sensor-1", through, 0, 2000, None, 1000)
    second = await feed.history("sensor-1", through, 0, 2000, first["next"], 1000)
    assert first["seed"] is None and len(first["reports"]) == 1000
    assert len(second["reports"]) == 1 and second["next"] is None
    assert first["reports"] + second["reports"] == sorted(
        reports, key=lambda row: row["sourceEventId"]
    )


async def test_history_missing_source_is_not_an_empty_success(hass, real_feed_storage):
    feed = ReportFeed(hass, "history-missing")
    await feed.append([report(1000)])
    page = await feed.reserve("run", None, 1000)
    index = await feed.index()
    await feed.store(f".blocks/{index['blocks'][0]['key']}").async_remove()
    with pytest.raises(HomeAssistantError, match="block unavailable"):
        await feed.history("sensor-1", page["through"], 0, 2000, None, 1000)
    with pytest.raises(FeedConflict):
        await feed.history(
            "sensor-1", {**page["through"], "epoch": "different"}, 0, 2000, None, 1000
        )
    with pytest.raises(FeedConflict):
        await feed.history("sensor-1", page["through"], 0, 86_400_001, None, 1000)


async def test_corrupt_reservation_is_rejected_before_loading_report_blocks(hass):
    feed = ReportFeed(hass, "reservation-corrupt")
    await feed.append([report(1000)])
    page = await feed.reserve("run", None, 1000)
    await feed.save(f".pages/{page['id']}", {"requestId": "run", "page": {**page, "count": 1001}})
    with patch.object(feed, "load_blob", side_effect=AssertionError("must validate first")):
        with pytest.raises(HomeAssistantError, match="Invalid source reservation"):
            await feed.read(page["id"])
