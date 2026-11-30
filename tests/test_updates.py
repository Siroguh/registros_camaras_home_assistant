"""Every-report capture, native lifecycle and Recorder recovery into the HA feed."""

import asyncio
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, patch

import pytest

from custom_components.registros_camaras.api import CannotConnect
from custom_components.registros_camaras.history import HistoryPage, InsertionPage
from custom_components.registros_camaras.report_feed import ReportFeed
from custom_components.registros_camaras.updates import Updates, reading
from homeassistant.core import State
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.storage import Store

_STORE_LOAD = Store._async_load
_STORE_WRITE = Store._async_write_data
_STORE_REMOVE = Store.async_remove


@pytest.fixture
def mock_recorder_before_hass(request):
    if "real_recorder" in request.node.name:
        request.getfixturevalue("recorder_db_url")


@pytest.fixture
def real_storage(hass, tmp_path):
    hass.config.config_dir = str(tmp_path)
    with (
        patch.object(Store, "_async_load", _STORE_LOAD),
        patch.object(Store, "_async_write_data", _STORE_WRITE),
        patch.object(Store, "async_remove", _STORE_REMOVE),
    ):
        yield


ASSIGNMENT = {
    "id": "temperature-1",
    "source": "https://home.example",
    "entityId": "sensor.temperature",
    "locationId": "chamber-1",
    "metric": "temperature",
    "position": 1,
    "startsAt": 0,
    "endsAt": None,
    "historyFrom": 0,
}


def manifest(assignments=None):
    return {
        "apiVersion": 1,
        "revision": 1,
        "assignments": [ASSIGNMENT] if assignments is None else assignments,
    }


def sample(n=0):
    return {
        "assignmentId": ASSIGNMENT["id"],
        "sourceEventId": f"report-{n}",
        "observedAt": 1000 + n,
        "metric": "temperature",
        "value": 20,
        "status": "valid",
    }


async def reports(feed):
    page = await feed.reserve("test", None, 1000)
    return (await feed.read(page["id"]))["reports"]


async def test_changed_and_identical_reports_are_copied_before_mapping_removal(
    hass, entry, real_storage
):
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    updates.subscribe()
    at = datetime.now(UTC)
    with patch("homeassistant.core.time.time", return_value=at.timestamp()):
        for value in (20, 20, 21, 20):
            hass.states.async_set(ASSIGNMENT["entityId"], str(value), {"unit_of_measurement": "°C"})
            await hass.async_block_till_done()
    copied = list(updates.pending)
    assert len({row["sourceEventId"] for row in copied}) == 4
    assert [row["value"] for row in copied] == [20, 20, 21, 20]
    assert len({row["observedAt"] for row in copied}) == 1
    updates.assignments = []
    await updates.stop()
    restored = ReportFeed(hass, entry.entry_id)
    await restored.initialize()
    assert await reports(restored) == copied
    assert not updates.pending


@pytest.mark.parametrize(
    "metric,value,unit,status",
    [
        ("temperature", "20", "", "valid"),
        ("temperature", "20", "°C", "valid"),
        ("temperature", "68", "°F", "invalid"),
        ("humidity", "20", "%", "valid"),
        ("humidity", "101", "%", "invalid"),
        ("humidity", "-1", "", "invalid"),
        ("temperature", "unavailable", "", "unavailable"),
        ("temperature", "unknown", "", "invalid"),
        ("temperature", "NaN", "", "invalid"),
        ("temperature", "Infinity", "", "invalid"),
    ],
)
def test_fixed_units_are_resolved_at_capture(metric, value, unit, status):
    at = datetime(2026, 11, 28, microsecond=1, tzinfo=UTC)
    state = State("sensor.test", value, {"unit_of_measurement": unit}, last_updated=at)
    row = reading({**ASSIGNMENT, "metric": metric}, state, at)
    assert row["status"] == status
    assert row["value"] == (float(value) if status == "valid" else None)
    assert row.keys() == {
        "assignmentId",
        "sourceEventId",
        "observedAt",
        "metric",
        "value",
        "status",
    }
    second = reading({**ASSIGNMENT, "metric": metric}, state, at + timedelta(microseconds=1))
    assert row["observedAt"] == second["observedAt"]
    assert row["sourceEventId"] != second["sourceEventId"]


async def test_shutdown_uses_homeassistant_final_write(hass, entry, raw, real_storage):
    from homeassistant.const import EVENT_HOMEASSISTANT_FINAL_WRITE
    from homeassistant.core import CoreState

    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.pending.append(sample())
    updates.stage_snapshot(raw)
    hass.set_state(CoreState.stopping)
    await updates.stop()
    hass.set_state(CoreState.final_write)
    hass.bus.async_fire(EVENT_HOMEASSISTANT_FINAL_WRITE)
    await hass.async_block_till_done()
    hass.set_state(CoreState.not_running)
    restored = Updates(hass, entry, AsyncMock())
    await restored.prepare()
    assert await reports(restored.feed) == [sample()]
    assert restored.source.data["snapshot"] == raw


async def test_failed_unload_retries_flush_on_homeassistant_shutdown(
    hass, entry, client, stream_manifest, real_storage
):
    hass.config.external_url = ASSIGNMENT["source"]
    stream_manifest.return_value = manifest()
    assert await hass.config_entries.async_setup(entry.entry_id)
    updates = entry.runtime_data.updates
    with patch.object(updates.feed, "append", side_effect=HomeAssistantError("disk failure")):
        hass.states.async_set(ASSIGNMENT["entityId"], "20")
        await hass.async_block_till_done()
        assert not await hass.config_entries.async_unload(entry.entry_id)
        assert len(updates.pending) == 1
    await hass.async_stop()
    restored = ReportFeed(hass, entry.entry_id)
    await restored.initialize()
    assert [row["value"] for row in await reports(restored)] == [20]


async def test_shutdown_joins_blocked_executor_and_survives_cancelled_caller(
    hass, entry, client, stream_manifest, real_storage
):
    import threading

    hass.config.external_url = ASSIGNMENT["source"]
    stream_manifest.return_value = manifest()
    assert await hass.config_entries.async_setup(entry.entry_id)
    updates = entry.runtime_data.updates
    entered = asyncio.Event()
    release = threading.Event()
    original = Store._write_prepared_data

    def write(store, mode, data):
        if ".blocks/" in store.key and not release.is_set():
            hass.loop.call_soon_threadsafe(entered.set)
            assert release.wait(5)
        original(store, mode, data)

    with patch.object(Store, "_write_prepared_data", write):
        hass.states.async_set(ASSIGNMENT["entityId"], "20")
        await asyncio.wait_for(entered.wait(), 5)
        hass.states.async_set(ASSIGNMENT["entityId"], "21")
        await hass.async_block_till_done()
        stopping = asyncio.create_task(updates.stop())
        try:
            await asyncio.wait_for(updates.stop_ready.wait(), 5)
            stopping.cancel()
            with pytest.raises(asyncio.CancelledError):
                await stopping
            assert not updates.stop_task.done()
        finally:
            release.set()
        await asyncio.wait_for(updates.stop(), 5)
    assert [row["value"] for row in await reports(updates.feed)] == [20, 21]
    assert all(task.done() for task in updates.tasks)
    assert not updates.tasks[0].cancelled()
    assert await hass.config_entries.async_unload(entry.entry_id)


async def test_offline_restart_captures_and_native_unload_removes_listeners(
    hass, entry, client, stream_manifest
):
    hass.config.external_url = ASSIGNMENT["source"]
    stream_manifest.return_value = manifest()
    assert await hass.config_entries.async_setup(entry.entry_id)
    assert await hass.config_entries.async_unload(entry.entry_id)
    client.side_effect = CannotConnect()
    stream_manifest.side_effect = CannotConnect()
    assert await hass.config_entries.async_setup(entry.entry_id)
    updates = entry.runtime_data.updates
    assert not entry.runtime_data.last_update_success
    for _ in range(2):
        hass.states.async_set(ASSIGNMENT["entityId"], "20")
        await hass.async_block_till_done()
    assert await hass.config_entries.async_unload(entry.entry_id)
    assert len(await reports(updates.feed)) == 2
    hass.states.async_set(ASSIGNMENT["entityId"], "21")
    await hass.async_block_till_done()
    assert not updates.pending and not updates.unsubscribers
    assert all(task.done() for task in updates.tasks)


async def test_buffer_overflow_is_explicit_and_existing_reports_flush(hass, entry, real_storage):
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    updates.subscribe()
    with patch("custom_components.registros_camaras.updates.MEMORY_REPORTS", 2):
        for value in (20, 20, 21):
            hass.states.async_set(ASSIGNMENT["entityId"], str(value))
            await hass.async_block_till_done()
        assert updates.paused and updates.unrecoverable_reports == 1
        assert not updates.unsubscribers
        await updates.stop()
    assert [row["value"] for row in await reports(updates.feed)] == [20, 20]


async def test_storage_failure_keeps_ram_and_shutdown_interrupts_backoff(hass, entry, real_storage):
    from homeassistant.util.file import WriteError

    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.pending.append(sample())
    entered = asyncio.Event()
    wait = updates.wait
    write = Store._async_write_data

    async def waiting(seconds):
        assert seconds == 30
        entered.set()
        await wait(seconds)

    async def fail(store, data):
        if ".blocks/" in store.key:
            raise WriteError("injected")
        await write(store, data)

    with patch.object(updates, "wait", side_effect=waiting):
        try:
            with patch.object(Store, "_async_write_data", fail):
                updates.tasks = [asyncio.create_task(updates.write_loop())]
                updates.write_ready.set()
                await asyncio.wait_for(entered.wait(), 5)
                assert list(updates.pending) == [sample()]
                assert (await updates.feed.index())["count"] == 0
        finally:
            await asyncio.wait_for(updates.stop(), 5)
    assert await reports(updates.feed) == [sample()]


async def test_manifest_removes_last_local_subscription(hass, entry):
    hass.config.external_url = ASSIGNMENT["source"]
    client = AsyncMock()
    updates = Updates(hass, entry, client)
    await updates.prepare()
    client.sensor_stream.return_value = manifest()
    await updates.refresh()
    assert updates.unsubscribers
    client.sensor_stream.return_value = manifest([])
    await updates.refresh()
    assert not updates.unsubscribers and not updates.assignments


@pytest.mark.parametrize("failure", ["reports", "progress"])
async def test_recorder_progress_never_skips_failed_page_and_restart_deduplicates(
    hass, entry, real_storage, failure
):
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    at = datetime.now(UTC) - timedelta(seconds=20)
    state = State(ASSIGNMENT["entityId"], "20", {"unit_of_measurement": "°C"}, last_updated=at)
    hass.config.components.add("recorder")
    recorder = AsyncMock()
    recorder.queue_task = lambda task: task.future.set_result(None)
    recorder.async_add_executor_job.side_effect = lambda work, *args: work(*args)
    with (
        patch("homeassistant.components.recorder.get_instance", return_value=recorder),
        patch(
            "custom_components.registros_camaras.updates.read_insertions",
            return_value=InsertionPage(None, None, False),
        ),
        patch(
            "custom_components.registros_camaras.updates.read_page",
            side_effect=lambda _h, _e, _s, end, _a, _g: HistoryPage([state], end, occurrences=[0]),
        ),
    ):
        target, method = (
            (updates.feed, "append") if failure == "reports" else (updates.source, "advance")
        )
        with patch.object(target, method, side_effect=HomeAssistantError("injected")):
            with pytest.raises(HomeAssistantError):
                await updates.recover()
        restored = Updates(hass, entry, AsyncMock())
        await restored.prepare()
        assert restored.source.data["cursors"] == {}
        restored.assignments = [ASSIGNMENT]
        await restored.recover()
    assert await reports(restored.feed) == [reading(ASSIGNMENT, state, at)]
    assert restored.source.data["cursors"][ASSIGNMENT["id"]] > int(at.timestamp() * 1000)


@pytest.mark.parametrize("history_first", [False, True, "delayed_live"])
@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("unit", ["°C", "°F"])
async def test_real_recorder_retains_capture_identity_with_missing_attributes(
    recorder_db_url,
    hass,
    entry,
    async_setup_recorder_instance,
    tmp_path,
    history_first,
    large,
    unit,
):
    recorder = await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'recorder.db'}", "commit_interval": 60}
    )
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    updates.subscribe()
    at = datetime.now(UTC)
    try:
        with patch("homeassistant.core.time.time", return_value=at.timestamp()):
            for value in (20, 21, 20):
                hass.states.async_set(
                    ASSIGNMENT["entityId"],
                    str(value),
                    {
                        "unit_of_measurement": unit,
                        "attribution": "excluded",
                        "large": "x" * (17000 if large else 1),
                    },
                )
                await hass.async_block_till_done()
        expected = list(updates.pending)
        if history_first == "delayed_live":
            updates.pending.clear()
        await recorder.async_block_till_done()
        if not history_first:
            await updates.flush_reports()
        with patch("custom_components.registros_camaras.updates.datetime") as clock:
            clock.now.return_value = at + timedelta(seconds=20)
            await updates.recover()
        if history_first == "delayed_live":
            updates.pending.extend(expected)
            if large:
                expected = [{**row, "value": None, "status": "invalid"} for row in expected]
        if history_first:
            await updates.flush_reports()
        assert await reports(updates.feed) == expected
    finally:
        await updates.stop()


async def test_real_recorder_tombstones_are_not_reports(
    recorder_db_url, hass, entry, async_setup_recorder_instance, tmp_path
):
    await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'recorder.db'}", "commit_interval": 60}
    )
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    at = datetime.now(UTC)
    for value in ("20", "", "unknown", "unavailable"):
        hass.states.async_set(ASSIGNMENT["entityId"], value, {"unit_of_measurement": "°C"})
        await hass.async_block_till_done()
    hass.states.async_remove(ASSIGNMENT["entityId"])
    await hass.async_block_till_done()
    with patch("custom_components.registros_camaras.updates.datetime") as clock:
        clock.now.return_value = at + timedelta(seconds=20)
        await updates.recover()
    assert [row["status"] for row in await reports(updates.feed)] == [
        "valid",
        "invalid",
        "invalid",
        "unavailable",
    ]


async def test_real_recorder_pages_preserve_coincident_identities_across_restart(
    recorder_db_url, hass, entry, async_setup_recorder_instance, tmp_path, real_storage
):
    await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'recorder.db'}", "commit_interval": 60}
    )
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    updates.subscribe()
    at = datetime.now(UTC).replace(microsecond=0)
    for millis, value in [(0, 19), (1, 20), (1, 21), (1, 20), (2, 22), (3, 23)]:
        with patch(
            "homeassistant.core.time.time",
            return_value=(at + timedelta(milliseconds=millis)).timestamp(),
        ):
            hass.states.async_set(ASSIGNMENT["entityId"], str(value), {"unit_of_measurement": "°C"})
            await hass.async_block_till_done()
    expected = list(updates.pending)
    updates.unsubscribe()
    with (
        patch("custom_components.registros_camaras.history.PAGE_REPORTS", 3),
        patch("custom_components.registros_camaras.updates.datetime") as clock,
    ):
        clock.now.return_value = at + timedelta(seconds=20)
        for _ in range(4):
            await updates.recover()
            updates = Updates(hass, entry, AsyncMock())
            await updates.prepare()
            updates.assignments = [ASSIGNMENT]
    assert await reports(updates.feed) == expected


async def test_recovery_progress_does_not_rewrite_dashboard_cache(hass, entry, raw, real_storage):
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    await updates.source.cache(snapshot=raw)
    save = updates.feed.save
    with patch.object(updates.feed, "save", wraps=save) as writes:
        for n in range(10):
            await updates.source.advance(ASSIGNMENT["id"], n)
    assert all(
        call.args[0] == ".capture" and "snapshot" not in call.args[1]
        for call in writes.call_args_list
    )
    restored = Updates(hass, entry, AsyncMock())
    await restored.prepare()
    assert restored.source.data["snapshot"] == raw
    assert restored.source.data["cursors"] == {ASSIGNMENT["id"]: 9}


async def test_real_recorder_coincident_pagination_retains_identity_after_failed_progress(
    recorder_db_url,
    hass,
    entry,
    async_setup_recorder_instance,
    tmp_path,
    real_storage,
):
    from custom_components.registros_camaras.history import read_page

    await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'recorder.db'}", "commit_interval": 60}
    )
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    updates.subscribe()
    at = datetime.now(UTC).replace(microsecond=123000)
    with patch("homeassistant.core.time.time", return_value=at.timestamp()):
        for index in range(11):
            hass.states.async_set(
                ASSIGNMENT["entityId"], str(20 + index % 2), {"unit_of_measurement": "°C"}
            )
            await hass.async_block_till_done()
    expected = list(updates.pending)
    updates.unsubscribe()
    page_sizes = []

    def bounded(*args):
        page = read_page(*args)
        page_sizes.append(len(page.states))
        return page

    with (
        patch("custom_components.registros_camaras.history.PAGE_REPORTS", 3),
        patch("custom_components.registros_camaras.updates.read_page", side_effect=bounded),
        patch("custom_components.registros_camaras.updates.datetime") as clock,
    ):
        clock.now.return_value = at + timedelta(seconds=20)
        for _ in range(10):
            await updates.recover()
            if (await updates.feed.index())["count"] >= 6:
                break
        assert (await updates.feed.index())["count"] == 6
        with patch.object(updates.source, "advance", side_effect=HomeAssistantError("injected")):
            with pytest.raises(HomeAssistantError):
                await updates.recover()
        for _ in range(5):
            updates = Updates(hass, entry, AsyncMock())
            await updates.prepare()
            updates.assignments = [ASSIGNMENT]
            await updates.recover()
    assert await reports(updates.feed) == expected
    assert max(page_sizes) <= 3
    assert updates.source.data["positions"] == {}


@pytest.mark.parametrize("failed_append", [False, True])
async def test_real_recorder_discovers_arbitrarily_late_insertions_after_restart(
    recorder_db_url,
    hass,
    entry,
    async_setup_recorder_instance,
    tmp_path,
    real_storage,
    failed_append,
):
    await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'recorder.db'}", "commit_interval": 60}
    )
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    now = datetime.now(UTC).replace(microsecond=0)
    old = now - timedelta(days=365)
    with patch("homeassistant.core.time.time", return_value=now.timestamp()):
        hass.states.async_set(ASSIGNMENT["entityId"], "21", {"unit_of_measurement": "°C"})
        await hass.async_block_till_done()
    with patch("custom_components.registros_camaras.updates.datetime") as clock:
        clock.now.return_value = now + timedelta(seconds=20)
        await updates.recover()
    first_cursor = updates.source.data["insertions"][ASSIGNMENT["id"]]
    assert updates.source.data["cursors"][ASSIGNMENT["id"]] > int(now.timestamp() * 1000)
    with patch("homeassistant.core.time.time", return_value=old.timestamp()):
        hass.states.async_set(ASSIGNMENT["entityId"], "19", {"unit_of_measurement": "°C"})
        await hass.async_block_till_done()
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    with patch("custom_components.registros_camaras.updates.datetime") as clock:
        clock.now.return_value = now + timedelta(seconds=30)
        if failed_append:
            with patch.object(updates.feed, "append", side_effect=HomeAssistantError("injected")):
                with pytest.raises(HomeAssistantError):
                    await updates.recover()
            # The persisted discovery checkpoint must carry its pending rewind.
            updates = Updates(hass, entry, AsyncMock())
            await updates.prepare()
            updates.assignments = [ASSIGNMENT]
            assert updates.source.data["cursors"][ASSIGNMENT["id"]] == int(old.timestamp() * 1000)
        await updates.recover()
        await updates.recover()
    recovered = await reports(updates.feed)
    assert [(r["value"], r["observedAt"]) for r in recovered] == [
        (21, int(now.timestamp() * 1000)),
        (19, int(old.timestamp() * 1000)),
    ]
    assert updates.source.data["insertions"][ASSIGNMENT["id"]]["id"] > first_cursor["id"]


async def test_real_recorder_missing_coincident_prefix_cannot_renumber_delivered_reports(
    recorder_db_url,
    hass,
    entry,
    async_setup_recorder_instance,
    tmp_path,
):
    from sqlalchemy import delete, select, update

    from custom_components.registros_camaras.history import HistoryUnavailable, read_page
    from homeassistant.components.recorder.db_schema import States
    from homeassistant.components.recorder.tasks import SynchronizeTask
    from homeassistant.components.recorder.util import session_scope

    recorder = await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'recorder.db'}", "commit_interval": 60}
    )
    at = datetime.now(UTC).replace(microsecond=0)
    with patch("homeassistant.core.time.time", return_value=at.timestamp()):
        for value in [20, 21, 20, 21]:
            hass.states.async_set(ASSIGNMENT["entityId"], str(value))
            await hass.async_block_till_done()
    committed = hass.loop.create_future()
    recorder.queue_task(SynchronizeTask(committed))
    await committed
    start = int(at.timestamp() * 1000)
    with patch("custom_components.registros_camaras.history.PAGE_REPORTS", 2):
        page = await recorder.async_add_executor_job(
            read_page, hass, ASSIGNMENT["entityId"], start, start + 1000
        )
    assert page.next is not None and page.next["prefixCount"] == 2

    def remove_prefix():
        with session_scope(hass=hass) as session:
            metadata_id = recorder.states_meta_manager.get(ASSIGNMENT["entityId"], session, False)
            first = session.scalar(
                select(States.state_id)
                .where(
                    States.metadata_id == metadata_id,
                    States.state_id < page.next["id"],
                )
                .order_by(States.state_id)
                .limit(1)
            )
            session.execute(
                update(States).where(States.old_state_id == first).values(old_state_id=None)
            )
            session.execute(delete(States).where(States.state_id == first))

    await recorder.async_add_executor_job(remove_prefix)
    with pytest.raises(HistoryUnavailable, match="prefix changed"):
        await recorder.async_add_executor_job(
            read_page, hass, ASSIGNMENT["entityId"], page.end, start + 1000, page.next
        )


@pytest.mark.parametrize("remove_anchor", [False, True])
async def test_real_recorder_lost_continuation_records_gap_and_recovers_later_reports(
    recorder_db_url,
    hass,
    entry,
    async_setup_recorder_instance,
    tmp_path,
    remove_anchor,
    real_storage,
):
    from sqlalchemy import delete, select, update

    from custom_components.registros_camaras.history import read_insertions, read_page
    from homeassistant.components.recorder.db_schema import States
    from homeassistant.components.recorder.tasks import SynchronizeTask
    from homeassistant.components.recorder.util import session_scope

    recorder = await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'gap.db'}", "commit_interval": 60}
    )
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    at = datetime.now(UTC).replace(microsecond=100)
    start = int(at.timestamp() * 1000)
    for seconds, value in [(0, 20), (0, 21), (0, 20), (0, 21), (0.0007, 22), (1, 23)]:
        with patch("homeassistant.core.time.time", return_value=at.timestamp() + seconds):
            hass.states.async_set(ASSIGNMENT["entityId"], str(value), {"unit_of_measurement": "°C"})
            await hass.async_block_till_done()
    committed = hass.loop.create_future()
    recorder.queue_task(SynchronizeTask(committed))
    await committed
    insertions = await recorder.async_add_executor_job(
        read_insertions, hass, ASSIGNMENT["entityId"], None
    )
    await updates.source.discover(ASSIGNMENT, insertions)
    with patch("custom_components.registros_camaras.history.PAGE_REPORTS", 2):
        page = await recorder.async_add_executor_job(
            read_page, hass, ASSIGNMENT["entityId"], start, start + 10000
        )
    initial = [reading(ASSIGNMENT, state, state.last_updated) for state in page.states]
    await updates.feed.append(initial)
    await updates.source.advance(ASSIGNMENT["id"], page.end, page.next)
    reserved = await updates.feed.reserve("before-purge", None, 1000)
    await updates.feed.acknowledge(reserved["id"], reserved["through"])

    def purge():
        with session_scope(hass=hass) as session:
            removed = (
                page.next["id"]
                if remove_anchor
                else session.scalar(
                    select(States.state_id)
                    .where(States.state_id < page.next["id"])
                    .order_by(States.state_id)
                    .limit(1)
                )
            )
            session.execute(
                update(States).where(States.old_state_id == removed).values(old_state_id=None)
            )
            session.execute(delete(States).where(States.state_id == removed))

    await recorder.async_add_executor_job(purge)
    with patch("custom_components.registros_camaras.updates.datetime") as clock:
        clock.now.return_value = at + timedelta(seconds=20)
        saved_position = dict(updates.source.data["positions"][ASSIGNMENT["id"]])
        save = updates.feed.save

        async def failed_gap(suffix, value):
            if suffix == ".gaps":
                raise HomeAssistantError("injected")
            await save(suffix, value)

        with patch.object(updates.feed, "save", side_effect=failed_gap):
            with pytest.raises(HomeAssistantError):
                await updates.recover()
        assert updates.source.data["positions"][ASSIGNMENT["id"]] == saved_position
        assert await updates.recover()
    assert updates.source.data["insertions"][ASSIGNMENT["id"]] == insertions.cursor
    assert updates.diagnostics()["recorder_gaps"] == {
        ASSIGNMENT["id"]: [{"fromMicros": start * 1000 + 100, "untilMicros": start * 1000 + 101}]
    }
    with patch("homeassistant.core.time.time", return_value=at.timestamp() + 2):
        hass.states.async_set(ASSIGNMENT["entityId"], "24", {"unit_of_measurement": "°C"})
        await hass.async_block_till_done()
    restored = Updates(hass, entry, AsyncMock())
    await restored.prepare()
    restored.assignments = [ASSIGNMENT]
    with patch("custom_components.registros_camaras.updates.datetime") as clock:
        clock.now.return_value = at + timedelta(seconds=30)
        await restored.recover()
    assert (await restored.feed.read(reserved["id"]))["reports"] == initial
    following = await restored.feed.reserve("after-gap", reserved["through"], 1000)
    assert [row["value"] for row in (await restored.feed.read(following["id"]))["reports"]] == [
        22,
        23,
        24,
    ]
    # Even an insertion-driven rewind cannot renumber the damaged group.
    with patch("homeassistant.core.time.time", return_value=at.timestamp()):
        hass.states.async_set(ASSIGNMENT["entityId"], "25", {"unit_of_measurement": "°C"})
        await hass.async_block_till_done()
    with patch("custom_components.registros_camaras.updates.datetime") as clock:
        clock.now.return_value = at + timedelta(seconds=40)
        await restored.recover()
    assert (await restored.feed.index())["count"] == 5
    assert (await restored.feed.read(reserved["id"]))["reports"] == initial
    assert restored.diagnostics()["recorder_gaps"] == updates.diagnostics()["recorder_gaps"]


async def test_real_recorder_thousand_gaps_keep_queries_bounded_on_rewind_and_later_pages(
    recorder_db_url, hass, async_setup_recorder_instance, tmp_path
):
    from custom_components.registros_camaras.history import read_page
    from homeassistant.components.recorder.tasks import SynchronizeTask

    recorder = await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'many-gaps.db'}", "commit_interval": 60}
    )
    at = datetime.now(UTC).replace(microsecond=0)
    micros = int(at.timestamp()) * 1_000_000
    gaps = [{"fromMicros": micros + n * 2, "untilMicros": micros + n * 2 + 1} for n in range(1000)]
    retained = []
    for n, delta in enumerate([0, 1, 126, 127, 128, 129, 1998, 1999, 3001, 10_000_001]):
        instant = at + timedelta(microseconds=delta)
        with patch("homeassistant.core.time.time", return_value=instant.timestamp()):
            hass.states.async_set(ASSIGNMENT["entityId"], str(n), {"unit_of_measurement": "°C"})
            await hass.async_block_till_done()
        if delta % 2 or delta > 2000:
            state = hass.states.get(ASSIGNMENT["entityId"])
            retained.append(reading(ASSIGNMENT, state, state.last_updated))
    committed = hass.loop.create_future()
    recorder.queue_task(SynchronizeTask(committed))
    await committed
    start = int(at.timestamp() * 1000)
    end = start + 11000
    # Historical exclusions entirely before the window must not grow SQL depth.
    later = await recorder.async_add_executor_job(
        read_page, hass, ASSIGNMENT["entityId"], start + 10000, end, None, gaps
    )
    assert [reading(ASSIGNMENT, state, state.last_updated) for state in later.states] == retained[
        -1:
    ]
    recovered, after = [], None
    with patch("custom_components.registros_camaras.history.PAGE_REPORTS", 2):
        for _ in range(10):
            page = await recorder.async_add_executor_job(
                read_page, hass, ASSIGNMENT["entityId"], start, end, after, gaps
            )
            assert len(page.states) <= 2
            recovered.extend(
                reading(ASSIGNMENT, state, state.last_updated) for state in page.states
            )
            start, after = page.end, page.next
            if start == end and after is None:
                break
    assert recovered == retained


@pytest.mark.parametrize("damage", ["missing", "replaced"])
async def test_real_recorder_insertion_anchor_reset_durably_rewinds_before_resuming(
    recorder_db_url, hass, entry, async_setup_recorder_instance, tmp_path, real_storage, damage
):
    from sqlalchemy import delete, update

    from custom_components.registros_camaras.history import read_insertions
    from homeassistant.components.recorder.db_schema import States
    from homeassistant.components.recorder.tasks import SynchronizeTask
    from homeassistant.components.recorder.util import session_scope

    recorder = await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'anchor.db'}", "commit_interval": 60}
    )
    now = datetime.now(UTC).replace(microsecond=0)
    old = now - timedelta(days=365)
    for at, value in [(old, "18"), (now, "20")]:
        with patch("homeassistant.core.time.time", return_value=at.timestamp()):
            hass.states.async_set(ASSIGNMENT["entityId"], value)
            await hass.async_block_till_done()
    committed = hass.loop.create_future()
    recorder.queue_task(SynchronizeTask(committed))
    await committed
    first = await recorder.async_add_executor_job(
        read_insertions, hass, ASSIGNMENT["entityId"], None
    )
    assert first.cursor is not None
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    await updates.source.discover(ASSIGNMENT, first)
    await updates.source.advance(ASSIGNMENT["id"], int(now.timestamp() * 1000) + 1)

    def damage_anchor():
        with session_scope(hass=hass) as session:
            if damage == "missing":
                session.execute(
                    update(States)
                    .where(States.old_state_id == first.cursor["id"])
                    .values(old_state_id=None)
                )
                session.execute(delete(States).where(States.state_id == first.cursor["id"]))
            else:
                session.execute(
                    update(States).where(States.state_id == first.cursor["id"]).values(state="19")
                )

    await recorder.async_add_executor_job(damage_anchor)
    discovered = await recorder.async_add_executor_job(
        read_insertions, hass, ASSIGNMENT["entityId"], first.cursor
    )
    assert discovered.reset
    assert discovered.oldest == int(old.timestamp() * 1000)
    assert discovered.cursor != first.cursor
    await updates.source.discover(ASSIGNMENT, discovered)
    restored = Updates(hass, entry, AsyncMock())
    await restored.prepare()
    assert restored.source.data["cursors"][ASSIGNMENT["id"]] == int(old.timestamp() * 1000)
    assert restored.source.data["insertions"][ASSIGNMENT["id"]] == discovered.cursor


@pytest.mark.parametrize("damage", ["missing", "snapshot", "manifest"])
async def test_rebuildable_cache_damage_preserves_source_and_progress(
    hass, entry, raw, real_storage, damage
):
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    await updates.source.cache(snapshot=raw, manifest=manifest())
    await updates.feed.append([sample()])
    await updates.source.advance(ASSIGNMENT["id"], 1234)
    original = await updates.feed.reserve("test", None, 1000)
    cache = updates.feed.store(".dashboard")
    if damage == "missing":
        await cache.async_remove()
    else:
        value = await cache.async_load()
        value[damage] = {"invalid": True}
        await cache.async_save(value)
    restored = Updates(hass, entry, AsyncMock())
    await restored.prepare()
    try:
        assert restored.source.data["cursors"] == {ASSIGNMENT["id"]: 1234}
        assert await restored.feed.reserve("test", None, 1000) == original
        assert await reports(restored.feed) == [sample()]
        assert ("snapshot" in restored.source.data) == (damage == "manifest")
        assert ("manifest" in restored.source.data) == (damage == "snapshot")
    finally:
        await restored.stop()


async def test_real_recorder_dequeued_report_waits_for_commit_before_progress(
    recorder_db_url, hass, entry, async_setup_recorder_instance, tmp_path
):
    import threading

    from homeassistant.const import EVENT_STATE_CHANGED

    recorder = await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'recorder.db'}", "commit_interval": 60}
    )
    updates = Updates(hass, entry, AsyncMock())
    await updates.prepare()
    updates.assignments = [ASSIGNMENT]
    at = datetime.now(UTC)
    entered, queued = asyncio.Event(), asyncio.Event()
    release = threading.Event()
    process, queue = recorder._process_one_event, recorder.queue_task

    def blocked(event):
        if (
            event.event_type == EVENT_STATE_CHANGED
            and event.data.get("entity_id") == ASSIGNMENT["entityId"]
        ):
            hass.loop.call_soon_threadsafe(entered.set)
            assert release.wait(5)
        process(event)

    def enqueue(task):
        queued.set()
        queue(task)

    with patch.object(recorder, "_process_one_event", blocked):
        hass.states.async_set(ASSIGNMENT["entityId"], "21", {"unit_of_measurement": "°C"})
        await asyncio.wait_for(entered.wait(), 5)
        with (
            patch.object(recorder, "queue_task", enqueue),
            patch("custom_components.registros_camaras.updates.datetime") as clock,
        ):
            clock.now.return_value = at + timedelta(seconds=20)
            recovery = asyncio.create_task(updates.recover())
            try:
                await asyncio.wait_for(queued.wait(), 5)
                assert not recovery.done()
                assert updates.source.data["cursors"] == {}
            finally:
                release.set()
            await asyncio.wait_for(recovery, 5)
    assert [row["value"] for row in await reports(updates.feed)] == [21]


@pytest.mark.parametrize("lookahead", [False, True])
@pytest.mark.parametrize("millis_offset", [0, 1, 123])
async def test_real_recorder_float_boundary_preserves_capture_identity(
    recorder_db_url, hass, entry, async_setup_recorder_instance, tmp_path, lookahead, millis_offset
):
    import math

    from custom_components.registros_camaras.history import read_page
    from homeassistant.components.recorder.tasks import SynchronizeTask

    recorder = await async_setup_recorder_instance(
        hass, {"db_url": f"sqlite:///{tmp_path / 'recorder.db'}", "commit_interval": 60}
    )
    updates = Updates(hass, entry, AsyncMock())
    updates.assignments = [ASSIGNMENT]
    updates.subscribe()
    boundary = datetime.now(UTC).replace(microsecond=millis_offset * 1000).timestamp()
    start, split, end = (
        int(boundary * 1000) - 1000,
        int(boundary * 1000),
        int(boundary * 1000) + 1000,
    )
    try:
        for at, value in [
            (boundary - 0.1, 10),
            (math.nextafter(boundary, -math.inf), 11),
            (boundary + 0.1, 12),
        ]:
            with patch("homeassistant.core.time.time", return_value=at):
                hass.states.async_set(ASSIGNMENT["entityId"], str(value))
                await hass.async_block_till_done()
        expected = list(updates.pending)
    finally:
        updates.unsubscribe()
    committed = hass.loop.create_future()
    recorder.queue_task(SynchronizeTask(committed))
    await committed

    async def page(first, last):
        return await recorder.async_add_executor_job(
            read_page, hass, ASSIGNMENT["entityId"], first, last
        )

    combined = await page(start, end)
    with patch(
        "custom_components.registros_camaras.history.PAGE_REPORTS", 1 if lookahead else 1000
    ):
        first = await page(start, end if lookahead else split)
    assert first.end == split
    second = await page(first.end, end)
    assert [reading(ASSIGNMENT, state, state.last_updated) for state in combined.states] == expected
    assert [
        reading(ASSIGNMENT, state, state.last_updated) for state in first.states + second.states
    ] == expected
