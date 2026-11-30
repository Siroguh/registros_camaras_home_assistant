"""HA-owned report history and delivery positions for the Alchemy monitor."""

import asyncio
from copy import deepcopy
import hashlib
from heapq import nsmallest
import json
import math
from uuid import uuid4

from homeassistant.const import EVENT_HOMEASSISTANT_FINAL_WRITE
from homeassistant.core import CoreState, HomeAssistant
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers.storage import Store

PAGE_SIZE = 1000


def block_key(value) -> bool:
    return (
        isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)
    )


def cursor(value, epoch: str, count: int) -> bool:
    return (
        isinstance(value, dict)
        and value.keys() == {"epoch", "offset"}
        and value["epoch"] == epoch
        and type(value["offset"]) is int
        and 0 <= value["offset"] <= count
    )


class FeedConflict(HomeAssistantError):
    """The consumer cursor or immutable report identity does not match."""


def digest(value) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    ).hexdigest()


def validate_report(report: dict) -> None:
    if not (
        isinstance(report, dict)
        and report.keys()
        == {"assignmentId", "sourceEventId", "observedAt", "metric", "value", "status"}
        and all(
            isinstance(report[key], str) and 0 < len(report[key]) <= 200
            for key in ("assignmentId", "sourceEventId")
        )
        and type(report["observedAt"]) is int
        and 0 <= report["observedAt"] <= 8_640_000_000_000_000
        and report["metric"] in {"temperature", "humidity"}
        and report["status"] in {"valid", "invalid", "unavailable"}
        and (
            type(report["value"]) in (int, float) and math.isfinite(report["value"])
            if report["status"] == "valid"
            else report["value"] is None
        )
    ):
        raise FeedConflict("Invalid report")


def validate_reservation(reservation, epoch: str, count: int) -> None:
    try:
        if (
            reservation.keys() != {"requestId", "page"}
            or not isinstance(reservation["requestId"], str)
            or not 0 < len(reservation["requestId"]) <= 200
        ):
            raise ValueError
        page = reservation["page"]
        if page.keys() != {"id", "after", "through", "count", "more"} or page["id"] != digest(
            [epoch, reservation["requestId"]]
        ):
            raise ValueError
        if not cursor(page["through"], epoch, count) or (
            page["after"] is not None and not cursor(page["after"], epoch, count)
        ):
            raise ValueError
        begin = page["after"]["offset"] if page["after"] else 0
        if (
            type(page["count"]) is not int
            or not 0 <= page["count"] <= PAGE_SIZE
            or page["through"]["offset"] - begin != page["count"]
            or type(page["more"]) is not bool
            or (not page["count"] and page["more"])
        ):
            raise ValueError
    except (KeyError, TypeError, ValueError, AttributeError) as err:
        raise HomeAssistantError("Invalid source reservation") from err


def validate_index(index) -> None:
    try:
        if not isinstance(index, dict) or index.keys() != {
            "epoch",
            "count",
            "acknowledged",
            "blocks",
            "identities",
            "pending",
            "last_ack",
        }:
            raise ValueError
        if (
            not isinstance(index["epoch"], str)
            or not 0 < len(index["epoch"]) <= 200
            or type(index["count"]) is not int
            or index["count"] < 0
        ):
            raise ValueError
        if index["acknowledged"] is not None and not cursor(
            index["acknowledged"], index["epoch"], index["count"]
        ):
            raise ValueError
        start = 0
        if not isinstance(index["blocks"], list) or not isinstance(index["identities"], dict):
            raise ValueError
        for block in index["blocks"]:
            if (
                block.keys() != {"key", "start", "count", "from", "until", "assignments"}
                or not block_key(block["key"])
                or type(block["start"]) is not int
                or block["start"] != start
                or type(block["count"]) is not int
                or not 1 <= block["count"] <= PAGE_SIZE
            ):
                raise ValueError
            if (
                not isinstance(block["assignments"], list)
                or not 1 <= len(block["assignments"]) <= block["count"]
                or any(
                    not isinstance(item, str) or not 0 < len(item) <= 200
                    for item in block["assignments"]
                )
            ):
                raise ValueError
            if (
                any(type(block[key]) is not int for key in ("from", "until"))
                or not 0 <= block["from"] <= block["until"] <= 8_640_000_000_000_000
            ):
                raise ValueError
            start += block["count"]
        if start != index["count"]:
            raise ValueError
        for prefix, key in index["identities"].items():
            if (
                not isinstance(prefix, str)
                or len(prefix) > 64
                or any(c not in "0123456789abcdef" for c in prefix)
                or not block_key(key)
            ):
                raise ValueError
            if any(prefix[:size] in index["identities"] for size in range(len(prefix))):
                raise ValueError
        if (
            index["count"]
            and sum(16 ** (64 - len(prefix)) for prefix in index["identities"]) != 16**64
        ):
            raise ValueError
        for name in ("pending", "last_ack"):
            reservation = index[name]
            if reservation is None:
                continue
            validate_reservation(reservation, index["epoch"], index["count"])
            page = reservation["page"]
            if name == "pending" and page["after"] != index["acknowledged"]:
                raise ValueError
            if name == "last_ack" and page["through"] != index["acknowledged"]:
                raise ValueError
    except (KeyError, TypeError, ValueError, AttributeError) as err:
        raise HomeAssistantError("Invalid report feed index") from err


class ReportFeed:
    """Atomic index over bounded native Store blocks; ACK never erases history."""

    def __init__(self, hass: HomeAssistant, entry_id: str) -> None:
        self.hass = hass
        self.key = f"registros_camaras.feed.{entry_id}"
        # Requests may outlive their config entry. Every instance using this storage
        # key must share the same lock, including replacement instances after reload.
        self.lock = hass.data.setdefault("registros_camaras.feed_locks", {}).setdefault(
            self.key, asyncio.Lock()
        )
        self.final_reports: list[dict] = []
        self.final_uncertain: set[tuple[str, str]] = set()
        self.final_pending = False

    def store(self, suffix: str = "") -> Store:
        return Store(
            self.hass,
            1,
            self.key + suffix,
            private=True,
            atomic_writes=True,
            serialize_in_event_loop=False,
        )

    async def save(self, suffix: str, value) -> None:
        task = self.hass.async_create_task(
            self.verified_save(suffix, value), "registros feed write"
        )
        cancelled = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
        task.result()
        if cancelled:
            raise asyncio.CancelledError

    async def verified_save(self, suffix: str, value) -> None:
        await self.store(suffix).async_save(value)
        if await self.store(suffix).async_load() != value:
            raise HomeAssistantError("Report feed write was not verified")

    async def index(self) -> dict:
        index = await self.store().async_load()
        if index is None:
            if await self.hass.async_add_executor_job(self.blob_keys):
                raise HomeAssistantError("Report feed index missing; source recovery required")
            index = {
                "epoch": str(uuid4()),
                "count": 0,
                "acknowledged": None,
                "blocks": [],
                "identities": {},
                "pending": None,
                "last_ack": None,
            }
            await self.save("", index)
        validate_index(index)
        return index

    async def initialize(self) -> None:
        async with self.lock:
            index = await self.index()
            retained = {block["key"] for block in index["blocks"]} | set(
                index["identities"].values()
            )
            for key in await self.hass.async_add_executor_job(self.blob_keys):
                if key not in retained:
                    await self.store(f".blocks/{key}").async_remove()

    def blob_keys(self) -> set[str]:
        from pathlib import Path

        directory = Path(self.hass.config.path(".storage", f"{self.key}.blocks"))
        return {
            path.name
            for path in directory.glob("*")
            if len(path.name) == 64 and all(c in "0123456789abcdef" for c in path.name)
        }

    async def load_blob(self, key: str):
        if not block_key(key):
            raise HomeAssistantError("Invalid report feed block reference")
        value = await self.store(f".blocks/{key}").async_load()
        if value is None or digest(value) != key:
            raise HomeAssistantError("Report feed block unavailable")
        return value

    async def blob(self, value) -> str:
        key = digest(value)
        await self.save(f".blocks/{key}", value)
        return key

    async def append(
        self, reports: list[dict], *, uncertain_units: frozenset[tuple[str, str]] = frozenset()
    ) -> None:
        if len(reports) > PAGE_SIZE:
            raise FeedConflict("Report append exceeds page size")
        for report in reports:
            validate_report(report)
        if self.hass.state is CoreState.stopping:
            self.final_reports.extend(deepcopy(reports))
            self.final_uncertain.update(uncertain_units)
            if not self.final_pending:
                self.final_pending = True
                self.hass.bus.async_listen_once(EVENT_HOMEASSISTANT_FINAL_WRITE, self.final_write)
            return
        async with self.lock:
            # Reload even after an uncertain write: never overwrite a committed index
            # with an in-memory version from before a cancelled or failed verification.
            index = await self.index()
            shards = {}
            added = []
            for report in reports:
                key = digest([report["assignmentId"], report["sourceEventId"]])
                # Hash-prefix leaves split at PAGE_SIZE; equal timestamps and arbitrary
                # source identities cannot create an unbounded daily identity file.
                shard = next(
                    (key[:size] for size in range(65) if key[:size] in index["identities"]), ""
                )
                if shard not in shards:
                    old = index["identities"].get(shard)
                    shards[shard] = await self.load_blob(old) if old else {}
                    values = shards[shard]
                    if (
                        not isinstance(values, dict)
                        or len(values) > PAGE_SIZE
                        or any(
                            not block_key(identity)
                            or not identity.startswith(shard)
                            or not isinstance(fingerprint, dict)
                            or fingerprint.keys() != {"report", "observation", "uncertainUnit"}
                            or not block_key(fingerprint["report"])
                            or not block_key(fingerprint["observation"])
                            or type(fingerprint["uncertainUnit"]) is not bool
                            for identity, fingerprint in values.items()
                        )
                    ):
                        raise HomeAssistantError("Invalid source identity index")
                identities = shards[shard]
                fingerprint = {
                    "report": digest(report),
                    "observation": digest(
                        {k: v for k, v in report.items() if k not in {"value", "status"}}
                    ),
                    "uncertainUnit": (report["assignmentId"], report["sourceEventId"])
                    in uncertain_units,
                }
                if key in identities:
                    previous = identities[key]
                    if previous["report"] != fingerprint["report"] and not (
                        previous["observation"] == fingerprint["observation"]
                        and (previous["uncertainUnit"] or fingerprint["uncertainUnit"])
                    ):
                        raise FeedConflict("Conflicting report identity")
                    # Recorder can omit oversized attributes. The first committed
                    # observation remains immutable, including in reserved pages.
                    # Missing units never turn an unknown measurement into Celsius.
                    continue
                identities[key] = fingerprint
                added.append(deepcopy(report))
            if not added:
                return
            blocks = deepcopy(index["blocks"])
            obsolete = set()
            offset = index["count"]
            remaining = added
            if blocks and blocks[-1]["count"] < PAGE_SIZE:
                tail = blocks.pop()
                obsolete.add(tail["key"])
                remaining = [*(await self.load_blob(tail["key"])), *remaining]
                offset = tail["start"]
            for start in range(0, len(remaining), PAGE_SIZE):
                rows = remaining[start : start + PAGE_SIZE]
                blocks.append(
                    {
                        "key": await self.blob(rows),
                        "start": offset + start,
                        "count": len(rows),
                        "from": min(row["observedAt"] for row in rows),
                        "until": max(row["observedAt"] for row in rows),
                        "assignments": sorted({row["assignmentId"] for row in rows}),
                    }
                )
            identities = dict(index["identities"])
            for shard, values in shards.items():
                if previous := identities.get(shard):
                    obsolete.add(previous)
                identities.pop(shard, None)
                await self.write_identities(identities, shard, values)
            await self.save(
                "",
                {
                    **index,
                    "count": index["count"] + len(added),
                    "blocks": blocks,
                    "identities": identities,
                },
            )
            retained = {block["key"] for block in blocks} | set(identities.values())
            for key in obsolete - retained:
                await self.store(f".blocks/{key}").async_remove()

    async def write_identities(self, index: dict, prefix: str, values: dict) -> None:
        if len(values) <= PAGE_SIZE:
            index[prefix] = await self.blob(values)
            return
        for digit in "0123456789abcdef":
            child = prefix + digit
            await self.write_identities(
                index, child, {key: value for key, value in values.items() if key.startswith(child)}
            )

    async def final_write(self, _) -> None:
        while self.final_reports:
            page = self.final_reports[:PAGE_SIZE]
            await self.append(page, uncertain_units=frozenset(self.final_uncertain))
            del self.final_reports[: len(page)]
        self.final_pending = False
        self.final_uncertain.clear()

    async def reserve(self, request_id: str, after: dict | None, limit: int) -> dict:
        if not isinstance(request_id, str) or not 0 < len(request_id) <= 200:
            raise FeedConflict("Invalid reservation identity")
        if type(limit) is not int or not 1 <= limit <= PAGE_SIZE:
            raise FeedConflict("Invalid page limit")
        async with self.lock:
            index = await self.index()
            if pending := index["pending"]:
                if pending["requestId"] != request_id or pending["page"]["after"] != after:
                    raise FeedConflict("Another page is awaiting evaluation")
                return deepcopy(pending["page"])
            if index["last_ack"] and index["last_ack"]["requestId"] == request_id:
                if index["last_ack"]["page"]["after"] != after:
                    raise FeedConflict("Reservation cursor changed")
                return deepcopy(index["last_ack"]["page"])
            if after != index["acknowledged"]:
                raise FeedConflict("Delivery cursor does not match")
            start = after["offset"] if after else 0
            end = min(start + limit, index["count"])
            page = {
                "id": digest([index["epoch"], request_id]),
                "after": deepcopy(after),
                "through": {"epoch": index["epoch"], "offset": end},
                "count": end - start,
                "more": end < index["count"],
            }
            reservation = await self.store(f".pages/{page['id']}").async_load()
            if reservation is None:
                reservation = {"requestId": request_id, "page": page}
                await self.save(f".pages/{page['id']}", reservation)
            validate_reservation(reservation, index["epoch"], index["count"])
            if reservation["requestId"] != request_id or reservation["page"]["after"] != after:
                raise FeedConflict("Reservation identity changed")
            await self.save("", {**index, "pending": reservation})
            return deepcopy(reservation["page"])

    async def read(self, page_id: str) -> dict:
        if (
            not isinstance(page_id, str)
            or len(page_id) != 64
            or any(c not in "0123456789abcdef" for c in page_id)
        ):
            raise FeedConflict("Invalid page identity")
        async with self.lock:
            reservation = await self.store(f".pages/{page_id}").async_load()
            if reservation is None:
                raise FeedConflict("Unknown page")
            index = await self.index()
            validate_reservation(reservation, index["epoch"], index["count"])
            page = reservation["page"]
            start = page["after"]["offset"] if page["after"] else 0
            end = page["through"]["offset"]
            rows = []
            for block in index["blocks"]:
                low, high = block["start"], block["start"] + block["count"]
                if low < end and high > start:
                    values = await self.load_blob(block["key"])
                    rows.extend(values[max(0, start - low) : min(len(values), end - low)])
            if len(rows) != page["count"] or page["through"]["epoch"] != index["epoch"]:
                raise HomeAssistantError("Source page is incomplete")
            return {"page": deepcopy(page), "reports": rows}

    async def acknowledge(self, page_id: str, through: dict) -> dict:
        async with self.lock:
            index = await self.index()
            pending = index["pending"]
            accepted = index["last_ack"]
            if pending is None or pending["page"]["id"] != page_id:
                if (
                    accepted is None
                    or accepted["page"]["id"] != page_id
                    or accepted["page"]["through"] != through
                ):
                    raise FeedConflict("Unexpected acknowledgement")
            else:
                if pending["page"]["through"] != through:
                    raise FeedConflict("Acknowledgement cursor changed")
                await self.save(
                    "",
                    {
                        **index,
                        "acknowledged": deepcopy(through),
                        "last_ack": pending,
                        "pending": None,
                    },
                )
            return {"acknowledged": True, "pageId": page_id}

    async def history(
        self,
        assignment_id: str,
        through: dict,
        start: int,
        until: int,
        after: dict | None,
        limit: int,
    ) -> dict:
        """Read one bounded source-time window as of an immutable delivery cutoff."""
        if (
            not isinstance(assignment_id, str)
            or not 0 < len(assignment_id) <= 200
            or type(start) is not int
            or type(until) is not int
            or not 0 <= start < until <= 8_640_000_000_000_000
            or until - start > 86_400_000
            or type(limit) is not int
            or not 1 <= limit <= PAGE_SIZE
        ):
            raise FeedConflict("Invalid history window")
        if after is not None and (
            not isinstance(after, dict)
            or after.keys() != {"observedAt", "sourceEventId"}
            or type(after["observedAt"]) is not int
            or not start <= after["observedAt"] < until
            or not isinstance(after["sourceEventId"], str)
        ):
            raise FeedConflict("Invalid history position")

        def order(row):
            return row["observedAt"], row["sourceEventId"]

        async with self.lock:
            index = await self.index()
            if not cursor(through, index["epoch"], index["count"]):
                raise FeedConflict("Invalid history cutoff")
            rows = []
            seed = None
            blocks = [
                block
                for block in index["blocks"]
                if block["start"] < through["offset"]
                and block["from"] < until
                and assignment_id in block["assignments"]
            ]
            if after is None:
                for block in sorted(
                    (block for block in blocks if block["from"] < start),
                    key=lambda block: block["until"],
                    reverse=True,
                ):
                    if seed is not None and block["until"] < seed["observedAt"]:
                        break
                    for row in await self.history_rows(block, through):
                        if (
                            row["assignmentId"] == assignment_id
                            and row["observedAt"] < start
                            and (seed is None or order(row) > order(seed))
                        ):
                            seed = row
            lower = after["observedAt"] if after is not None else start
            for block in sorted(
                (block for block in blocks if block["until"] >= lower),
                key=lambda block: block["from"],
            ):
                # Every unseen block starts strictly after the selected lookahead.
                # Equal-time blocks still need inspection to retain all identities.
                if len(rows) > limit and block["from"] > rows[limit]["observedAt"]:
                    break
                for row in await self.history_rows(block, through):
                    if row["assignmentId"] != assignment_id:
                        continue
                    if start <= row["observedAt"] < until and (
                        after is None or order(row) > order(after)
                    ):
                        rows.append(row)
                rows = nsmallest(limit + 1, rows, key=order)
            more = len(rows) > limit
            rows = rows[:limit]
            last = rows[-1] if more else None
            return {
                "assignmentId": assignment_id,
                "through": deepcopy(through),
                "from": start,
                "until": until,
                "after": deepcopy(after),
                "seed": seed,
                "reports": rows,
                "next": {"observedAt": last["observedAt"], "sourceEventId": last["sourceEventId"]}
                if last
                else None,
            }

    async def history_rows(self, block: dict, through: dict) -> list[dict]:
        values = await self.load_blob(block["key"])
        if not isinstance(values, list) or len(values) != block["count"]:
            raise HomeAssistantError("Source history is incomplete")
        return values[: through["offset"] - block["start"]]
