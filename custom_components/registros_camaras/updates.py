"""Capture every selected HA report into the HA-owned monitor source."""

import asyncio
from collections import deque
from collections.abc import Callable
from copy import deepcopy
from datetime import UTC, datetime
import hashlib
import json
import logging
import math
from typing import TYPE_CHECKING
from uuid import uuid4

from homeassistant.const import CONF_URL, EVENT_HOMEASSISTANT_STOP
from homeassistant.core import Event, HassJob, HomeAssistant, callback
from homeassistant.helpers import entity_registry
from homeassistant.helpers.event import (
    async_track_state_change_event,
    async_track_state_report_event,
)

from .api import CannotConnect, IncompatibleApi, RegistrosClient, normalize_url
from .const import CONF_CENTRE_ID, DOMAIN
from .history import HistoryUnavailable, read_insertions, read_page
from .report_feed import PAGE_SIZE, ReportFeed
from .source_state import SourceState

if TYPE_CHECKING:
    from .coordinator import RegistrosConfigEntry

_LOGGER = logging.getLogger(__name__)
SNAPSHOT_INTERVAL_SECONDS = 60
MEMORY_REPORTS = 10000


def reading(assignment: dict, state, at: datetime) -> dict:
    """Copy immediately: HA mutates State.last_reported on equal-value reports."""
    try:
        value = float(state.state)
    except ValueError, TypeError:
        value = math.nan
    metric = assignment["metric"]
    unit = state.attributes.get("unit_of_measurement", "")
    units = {"", "°C", "C", "celsius"} if metric == "temperature" else {"", "%"}
    valid = (
        math.isfinite(value)
        and isinstance(unit, str)
        and unit in units
        and (metric != "humidity" or 0 <= value <= 100)
    )
    return {
        "assignmentId": assignment["id"],
        "sourceEventId": at.astimezone(UTC).isoformat()
        + ":change:"
        + hashlib.sha256(state.state.encode()).hexdigest(),
        "observedAt": int(at.timestamp() * 1000),
        "metric": metric,
        "value": value if valid else None,
        "status": (
            "valid" if valid else "unavailable" if state.state == "unavailable" else "invalid"
        ),
    }


class Updates:
    def __init__(
        self, hass: HomeAssistant, entry: RegistrosConfigEntry, client: RegistrosClient
    ) -> None:
        self.hass = hass
        self.entry = entry
        self.client = client
        self.feed = ReportFeed(hass, entry.entry_id)
        destination = hashlib.sha256(
            json.dumps([normalize_url(entry.data[CONF_URL]), entry.data[CONF_CENTRE_ID]]).encode()
        ).hexdigest()
        self.source = SourceState(self.feed, destination, entry.data[CONF_CENTRE_ID])
        self.pending: deque[dict] = deque()
        self.assignments: list[dict] = []
        self.unsubscribers: list[Callable[[], None]] = []
        self.tasks: list[asyncio.Task] = []
        self.write_ready = asyncio.Event()
        self.stop_ready = asyncio.Event()
        self.stopping = False
        self.paused = False
        self.error: str | None = None
        self.recovery_error: str | None = None
        self.unrecoverable_reports = 0
        self.prepared = False
        self.change_counts: dict[str, tuple[datetime, dict[str, int]]] = {}
        self.stop_task: asyncio.Task | None = None
        self.snapshot_pending: dict | None = None
        self.snapshot_next_write = 0.0
        self.snapshot_timer: asyncio.TimerHandle | None = None
        self.cache_error: str | None = None
        self.recovery_offset = 0

    async def prepare(self) -> None:
        if self.prepared:
            return
        await self.feed.initialize()
        await self.source.initialize()
        self.prepared = True
        if "manifest" in self.source.data:
            # Install listeners before either HTTP request can wait on an offline server.
            await self.apply_manifest(self.source.data["manifest"])

    async def start(self) -> None:
        await self.prepare()
        try:
            await self.refresh()
        except CannotConnect:
            if "manifest" not in self.source.data:
                raise
            await self.apply_manifest(self.source.data["manifest"])
            self.recovery_error = "Offline: capturing with last verified sensor mappings"
        for name, coroutine in (
            ("writer", self.write_loop()),
            ("recovery", self.recover_loop()),
        ):
            self.tasks.append(
                self.entry.async_create_background_task(
                    self.hass,
                    coroutine,
                    f"registros updates {name}",
                    eager_start=False,
                )
            )
        self.entry.async_on_unload(self.hass.async_add_shutdown_job(HassJob(self.stop)))
        self.entry.async_on_unload(
            self.hass.bus.async_listen_once(EVENT_HOMEASSISTANT_STOP, self.on_stop)
        )

    def unsubscribe(self) -> None:
        for unsubscribe in self.unsubscribers:
            unsubscribe()
        self.unsubscribers.clear()

    async def stop(self) -> None:
        self.stopping = True
        if self.snapshot_timer is not None:
            self.snapshot_timer.cancel()
            self.snapshot_timer = None
        self.unsubscribe()
        self.stop_ready.set()
        self.write_ready.set()
        if self.stop_task is None or (
            self.stop_task.done()
            and (self.stop_task.cancelled() or self.stop_task.exception() is not None)
        ):
            self.stop_task = self.hass.async_create_task(
                self.finish_stop(), "registros flush on stop"
            )
        # HA may time out the shutdown job; the local flush must outlive that caller.
        await asyncio.shield(self.stop_task)

    async def on_stop(self, _: Event) -> None:
        await self.stop()

    async def finish_stop(self) -> None:
        # Mapping refresh and Recorder work cannot hold up captured reports.
        for task in self.tasks[1:]:
            if not task.done():
                task.cancel()
        await asyncio.gather(*self.tasks[:1], return_exceptions=True)
        while self.pending:
            await self.flush_reports()
        await self.flush_snapshot()
        await asyncio.gather(*self.tasks[1:], return_exceptions=True)

    @callback
    def stage_snapshot(self, snapshot: dict) -> None:
        """Coalesce only the rebuildable dashboard cache, never sensor reports."""
        self.snapshot_pending = deepcopy(snapshot)
        self.write_ready.set()

    async def flush_snapshot(self) -> None:
        snapshot = self.snapshot_pending
        if snapshot is not None:
            await self.source.cache(snapshot=snapshot)
            if self.snapshot_pending is snapshot:
                self.snapshot_pending = None
            self.snapshot_next_write = self.hass.loop.time() + SNAPSHOT_INTERVAL_SECONDS
            self.cache_error = None

    def schedule_snapshot(self, delay: float) -> None:
        if self.snapshot_timer is not None:
            self.snapshot_timer.cancel()
        self.snapshot_timer = self.hass.loop.call_later(delay, self.write_ready.set)

    async def wait(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self.stop_ready.wait(), seconds)
        except TimeoutError:
            pass

    async def refresh(self) -> None:
        manifest = await self.client.sensor_stream()
        await self.apply_manifest(manifest)
        await self.source.cache(manifest=manifest)

    async def apply_manifest(self, manifest: dict) -> None:
        sources = {
            url.rstrip("/")
            for url in (self.hass.config.external_url, self.hass.config.internal_url)
            if url
        }
        assignments = [a for a in manifest["assignments"] if a["source"].rstrip("/") in sources]
        if manifest["assignments"] and not assignments:
            self.recovery_error = (
                "HA internal/external URL does not match a configured sensor source"
            )
        registry = entity_registry.async_get(self.hass)
        if any(
            (registered := registry.async_get(a["entityId"])) is not None
            and registered.platform == DOMAIN
            for a in assignments
        ):
            raise IncompatibleApi("Registros output entities cannot be sensor inputs")
        for assignment in assignments:
            previous = next((a for a in self.assignments if a["id"] == assignment["id"]), None)
            if previous is not None and any(
                previous[key] != assignment[key]
                for key in ("metric", "source", "entityId", "startsAt", "historyFrom")
            ):
                raise IncompatibleApi("Sensor assignment identity changed")
        self.assignments = assignments
        self.subscribe()

    def subscribe(self) -> None:
        self.unsubscribe()
        if self.paused or self.stopping:
            return
        entities = {a["entityId"] for a in self.assignments if a["endsAt"] is None}
        if entities:
            self.unsubscribers = [
                async_track_state_change_event(self.hass, entities, self.capture),
                async_track_state_report_event(self.hass, entities, self.capture),
            ]

    @callback
    def capture(self, event: Event) -> None:
        state = event.data.get("new_state")
        if state is None:
            return
        at = event.data.get("last_reported", state.last_updated)
        for assignment in self.assignments:
            if assignment["entityId"] != state.entity_id or assignment["endsAt"] is not None:
                continue
            row = reading(assignment, state, at)
            if "last_reported" in event.data:
                # Equal reports are not Recorder rows; even coincident timestamps are distinct.
                row["sourceEventId"] += f":report:{uuid4()}"
            else:
                previous_at, counts = self.change_counts.get(assignment["id"], (at, {}))
                if previous_at != at:
                    counts = {}
                key = row["sourceEventId"]
                occurrence = counts.get(key, 0)
                counts[key] = occurrence + 1
                self.change_counts[assignment["id"]] = (at, counts)
                if occurrence:
                    row["sourceEventId"] += f":occurrence:{occurrence}"
            if row["observedAt"] < assignment["startsAt"]:
                continue
            if len(self.pending) >= MEMORY_REPORTS:
                self.paused = True
                self.error = "Local buffer full: capture paused; equal-value reports may be missing"
                self.unrecoverable_reports += 1
                self.unsubscribe()
                _LOGGER.error(self.error)
                break
            self.pending.append(row)
        self.write_ready.set()

    async def write_loop(self) -> None:
        while not self.stopping:
            await self.write_ready.wait()
            self.write_ready.clear()
            while not self.stopping:
                # Cache failures must not prevent report persistence.
                if self.snapshot_pending is not None:
                    delay = self.snapshot_next_write - self.hass.loop.time()
                    if delay > 0:
                        self.schedule_snapshot(delay)
                    else:
                        try:
                            await self.flush_snapshot()
                        except Exception as err:
                            self.cache_error = f"Dashboard cache pending ({type(err).__name__})"
                            self.snapshot_next_write = self.hass.loop.time() + 30
                            self.schedule_snapshot(30)
                if not self.pending or self.stopping:
                    break
                try:
                    await self.flush_reports()
                except Exception as err:
                    # Never remove a report when persistence fails.
                    self.error = f"Local persistence failed ({type(err).__name__})"
                    _LOGGER.error(self.error)
                    await self.wait(30)
                    continue
                if self.paused and len(self.pending) < MEMORY_REPORTS:
                    self.paused = False
                    self.subscribe()

    async def flush_reports(self) -> None:
        rows = list(self.pending)[:PAGE_SIZE]
        await self.feed.append(rows)
        for _ in rows:
            self.pending.popleft()
        self.error = None

    async def recover(self) -> bool:
        """Recorder supplements capture; it cannot reconstruct unrecorded equal reports."""
        if "recorder" not in self.hass.config.components:
            self.recovery_error = (
                "Recorder unavailable; only persisted live reports can be recovered"
            )
            return False
        from homeassistant.components.recorder import get_instance
        from homeassistant.components.recorder.tasks import SynchronizeTask

        until = int(datetime.now(UTC).timestamp() * 1000) - 10000
        recorder = get_instance(self.hass)
        # Freeze the window first, then synchronize the writer before querying readers.
        # Always enqueue: Recorder's optional fast-path future can miss a dequeued event.
        committed = self.hass.loop.create_future()
        recorder.queue_task(SynchronizeTask(committed))
        async with asyncio.timeout(30):
            await committed
        more = False
        self.recovery_error = None
        assignments = (
            self.assignments[self.recovery_offset :] + self.assignments[: self.recovery_offset]
        )
        self.recovery_offset = (self.recovery_offset + 1) % max(1, len(self.assignments))
        for assignment in assignments:
            if self.stopping:
                return False
            insertions = await recorder.async_add_executor_job(
                read_insertions,
                self.hass,
                assignment["entityId"],
                self.source.data["insertions"].get(assignment["id"]),
            )
            await self.source.discover(assignment, insertions)
            more = more or insertions.more
            target = min(until, assignment["endsAt"]) if assignment["endsAt"] is not None else until
            start = self.source.data["cursors"].get(assignment["id"], assignment["historyFrom"])
            # The indexed native reader caps actual rows, not elapsed time. An empty
            # interval (including epoch -> retained history) costs one bounded query.
            original_start = start
            start, end = self.source.recovery_window(assignment["id"], start, target)
            if start != original_start:
                await self.source.advance(assignment["id"], start)
            if end <= start:
                continue
            try:
                page = await recorder.async_add_executor_job(
                    read_page,
                    self.hass,
                    assignment["entityId"],
                    start,
                    end,
                    self.source.data["positions"].get(assignment["id"]),
                )
            except HistoryUnavailable:
                position = self.source.data["positions"].get(assignment["id"])
                if position is None:
                    raise
                # A continuation exists only inside the current millisecond bucket.
                lost_at = start
                await self.source.record_gap(assignment["id"], lost_at, lost_at + 1)
                await self.source.advance(assignment["id"], lost_at + 1)
                self.recovery_error = "Recorder continuation lost; gap retained in diagnostics"
                more = True
                continue
            end = page.end
            rows = []
            uncertain_units = set()
            captured = {(row["assignmentId"], row["sourceEventId"]): row for row in self.pending}
            for state, occurrence in zip(page.states, page.occurrences, strict=True):
                if not start <= int(state.last_updated.timestamp() * 1000) < target:
                    continue
                row = reading(assignment, state, state.last_updated)
                if occurrence:
                    row["sourceEventId"] += f":occurrence:{occurrence}"
                if "unit_of_measurement" not in state.attributes:
                    identity = (row["assignmentId"], row["sourceEventId"])
                    if identity in captured:
                        row = deepcopy(captured[identity])
                    else:
                        uncertain_units.add(identity)
                        if row["status"] == "valid":
                            row = {**row, "status": "invalid", "value": None}
                rows.append(row)
            await self.feed.append(rows, uncertain_units=frozenset(uncertain_units))
            # If this metadata write fails, replay deduplicates already retained reports.
            await self.source.advance(assignment["id"], end, page.next)
            more = more or page.next is not None or end < target
        return more

    async def recover_loop(self) -> None:
        next_refresh = self.hass.loop.time() + 300
        while not self.stopping:
            more = False
            try:
                more = await self.recover()
            except Exception as err:
                self.recovery_error = f"Recorder recovery pending ({type(err).__name__})"
            await self.wait(0.1 if more else 300)
            if not self.stopping and self.hass.loop.time() >= next_refresh:
                try:
                    await self.refresh()
                except Exception as err:
                    self.recovery_error = f"Sensor mapping refresh pending ({type(err).__name__})"
                next_refresh = self.hass.loop.time() + 300

    def diagnostics(self) -> dict:
        return {
            "awaiting_local_persistence": len(self.pending),
            "capture_paused": self.paused,
            "persistence_error": self.error,
            "recovery_error": self.recovery_error,
            "capture_overflows": self.unrecoverable_reports,
            "dashboard_cache_pending": self.snapshot_pending is not None,
            "dashboard_cache_error": self.cache_error,
            "recorder_gaps": deepcopy(self.source.gaps),
        }
