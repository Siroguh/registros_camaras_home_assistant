"""Capture metadata and the rebuildable dashboard cache, without an outbound queue."""

import asyncio
from copy import deepcopy
import math

from homeassistant.const import EVENT_HOMEASSISTANT_FINAL_WRITE
from homeassistant.core import CoreState
from homeassistant.exceptions import HomeAssistantError

from .api import IncompatibleApi, decode_sensor_stream, decode_snapshot
from .report_feed import ReportFeed, block_key


class SourceState:
    def __init__(self, feed: ReportFeed, destination: str, centre_id: str) -> None:
        self.feed = feed
        self.destination = destination
        self.centre_id = centre_id
        self.lock = asyncio.Lock()
        self.data: dict = {}
        self.gaps: dict[str, list[dict]] = {}
        self.final_pending = False

    async def initialize(self) -> None:
        value = await self.feed.store(".capture").async_load()
        index = await self.feed.index()
        if value is None:
            if index["count"]:
                raise HomeAssistantError("Capture metadata missing")
            value = {
                "destination": self.destination,
                "cursors": {},
                "insertions": {},
                "positions": {},
            }
        if (
            not isinstance(value, dict)
            or value.keys() != {"destination", "cursors", "insertions", "positions"}
            or not isinstance(value["destination"], str)
            or not isinstance(value["cursors"], dict)
            or not isinstance(value["insertions"], dict)
            or not isinstance(value["positions"], dict)
        ):
            raise HomeAssistantError("Invalid capture metadata")
        if any(
            not isinstance(key, str) or type(at) is not int or at < 0
            for key, at in value["cursors"].items()
        ):
            raise HomeAssistantError("Invalid Recorder progress")
        if any(
            not isinstance(key, str)
            or not isinstance(cursor, dict)
            or cursor.keys() != {"id", "identity"}
            or type(cursor["id"]) is not int
            or cursor["id"] <= 0
            or not block_key(cursor["identity"])
            for key, cursor in value["insertions"].items()
        ):
            raise HomeAssistantError("Invalid Recorder insertion progress")
        if any(
            not isinstance(key, str)
            or key not in value["cursors"]
            or not isinstance(cursor, dict)
            or cursor.keys() != {"id", "at", "identity", "prefixCount"}
            or type(cursor["id"]) is not int
            or cursor["id"] <= 0
            or type(cursor["at"]) not in (int, float)
            or not math.isfinite(cursor["at"])
            or cursor["at"] < 0
            or type(cursor["prefixCount"]) is not int
            or cursor["prefixCount"] <= 0
            or not block_key(cursor["identity"])
            for key, cursor in value["positions"].items()
        ):
            raise HomeAssistantError("Invalid Recorder page position")
        if value["destination"] != self.destination:
            raise HomeAssistantError("Source archive belongs to another destination")
        await self.feed.save(".capture", value)
        self.data = value
        gaps = await self.feed.store(".gaps").async_load()
        if gaps is not None:
            if not isinstance(gaps, dict) or any(
                not isinstance(key, str)
                or not isinstance(spans, list)
                or any(
                    not isinstance(span, dict)
                    or span.keys() != {"from", "until"}
                    or type(span["from"]) is not int
                    or type(span["until"]) is not int
                    or not 0 <= span["from"] < span["until"]
                    for span in spans
                )
                for key, spans in gaps.items()
            ):
                raise HomeAssistantError("Invalid Recorder gaps")
            self.gaps = gaps
        cached = await self.feed.store(".dashboard").async_load()
        if isinstance(cached, dict) and cached.get("destination") == self.destination:
            for key, decode in (
                ("manifest", decode_sensor_stream),
                ("snapshot", lambda raw: decode_snapshot(raw, self.centre_id)),
            ):
                if key in cached:
                    try:
                        decode(cached[key])
                    except IncompatibleApi:
                        continue
                    self.data[key] = cached[key]

    async def save(self, value: dict) -> None:
        if self.feed.hass.state is CoreState.stopping:
            self.data = deepcopy(value)
            if not self.final_pending:
                self.final_pending = True
                self.feed.hass.bus.async_listen_once(
                    EVENT_HOMEASSISTANT_FINAL_WRITE, self.final_write
                )
            return
        await self.feed.save(
            ".dashboard",
            {key: value[key] for key in ("destination", "manifest", "snapshot") if key in value},
        )
        self.data = deepcopy(value)

    async def final_write(self, _) -> None:
        async with self.lock:
            await self.save(self.data)
            self.final_pending = False

    async def cache(self, **fields) -> None:
        if fields.keys() - {"manifest", "snapshot"}:
            raise ValueError("Unknown source cache field")
        if "manifest" in fields:
            decode_sensor_stream(fields["manifest"])
        if "snapshot" in fields:
            decode_snapshot(fields["snapshot"], self.centre_id)
        async with self.lock:
            await self.save({**self.data, **deepcopy(fields)})

    async def advance(self, assignment_id: str, at: int, position: dict | None = None) -> None:
        """Only after feed.append has durably retained the entire Recorder page."""
        async with self.lock:
            # Deferred FINAL_WRITE report blocks are not durable yet. Replay this page.
            if self.feed.hass.state is CoreState.stopping:
                return
            cursors = {
                **self.data["cursors"],
                assignment_id: max(at, self.data["cursors"].get(assignment_id, 0)),
            }
            positions = dict(self.data["positions"])
            if position is None:
                positions.pop(assignment_id, None)
            else:
                positions[assignment_id] = position
            await self.feed.save(
                ".capture",
                {
                    "destination": self.destination,
                    "cursors": cursors,
                    "insertions": self.data["insertions"],
                    "positions": positions,
                },
            )
            self.data = {**self.data, "cursors": cursors, "positions": positions}

    async def record_gap(self, assignment_id: str, start: int, until: int) -> None:
        """Persist uncertainty before moving past an unverifiable occurrence group."""
        async with self.lock:
            if self.feed.hass.state is CoreState.stopping:
                return
            spans = sorted(
                [*self.gaps.get(assignment_id, []), {"from": start, "until": until}],
                key=lambda span: span["from"],
            )
            merged = []
            for span in spans:
                if merged and span["from"] <= merged[-1]["until"]:
                    merged[-1]["until"] = max(merged[-1]["until"], span["until"])
                else:
                    merged.append(dict(span))
            gaps = {**self.gaps, assignment_id: merged}
            await self.feed.save(".gaps", gaps)
            self.gaps = gaps

    def recovery_window(self, assignment_id: str, start: int, end: int) -> tuple[int, int]:
        # A rewind must not renumber previously delivered coincident identities.
        for span in self.gaps.get(assignment_id, []):
            if span["until"] <= start:
                continue
            if span["from"] > start:
                return start, min(end, span["from"])
            start = span["until"]
        return start, end

    async def discover(self, assignment: dict, page) -> None:
        """Persist the rewind together with discovery progress before reading reports."""
        async with self.lock:
            if self.feed.hass.state is CoreState.stopping:
                return
            cursors = dict(self.data["cursors"])
            insertions = dict(self.data["insertions"])
            positions = dict(self.data["positions"])
            key = assignment["id"]
            if page.cursor is None:
                insertions.pop(key, None)
            else:
                insertions[key] = page.cursor
            if page.oldest is not None:
                start = max(page.oldest, assignment["historyFrom"])
                if start <= cursors.get(key, assignment["historyFrom"]):
                    positions.pop(key, None)
                cursors[key] = min(start, cursors.get(key, assignment["historyFrom"]))
            if page.reset:
                positions.pop(key, None)
            await self.feed.save(
                ".capture",
                {
                    "destination": self.destination,
                    "cursors": cursors,
                    "insertions": insertions,
                    "positions": positions,
                },
            )
            self.data = {
                **self.data,
                "cursors": cursors,
                "insertions": insertions,
                "positions": positions,
            }
