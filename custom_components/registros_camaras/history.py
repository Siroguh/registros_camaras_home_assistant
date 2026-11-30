"""Bounded Recorder reads using HA's own query, session and state conversion.

HA 2026.10.3's public get_significant_states has no row limit; the alternative
state_changes_during_period(limit=...) drops attribute-only reports. Isolate the
native history builders here, adding a row cap and deterministic tie order.
The native metadata_id/last_updated_ts range query seeks retained rows directly;
an exhausted page proves the rest of the requested interval empty. Recovery can
therefore start at historyFrom=0 without iterating empty time windows. Each pass
materializes at most PAGE_REPORTS + 1 observations, independent of the interval's
age. A separate native insertion cursor discovers late rows and durably rewinds
the affected observation range. Coincident groups continue by timestamp/row ID;
bounded grouped counts retain occurrence identity without retaining the group.
There is no database connection, SQL text, or schema maintained by this adapter.
Keep real-Recorder compatibility tests when updating the minimum HA version.
"""

from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
import math

from homeassistant.const import (
    COMPRESSED_STATE_ATTRIBUTES,
    COMPRESSED_STATE_LAST_UPDATED,
    COMPRESSED_STATE_STATE,
)
from homeassistant.core import HomeAssistant, State
from homeassistant.exceptions import HomeAssistantError

from .report_feed import digest

PAGE_REPORTS = 1000
GAPS_PER_QUERY = 64


class HistoryUnavailable(HomeAssistantError):
    """A continuation cannot be verified against the retained native source."""


@dataclass(frozen=True)
class HistoryPage:
    states: list[State]
    end: int
    next: dict | None = None
    occurrences: list[int] = field(default_factory=list)


@dataclass(frozen=True)
class InsertionPage:
    cursor: dict | None
    oldest: int | None
    more: bool
    reset: bool = False


def insertion_identity(row) -> str:
    return digest(
        [
            row.state_id,
            row.last_updated_ts,
            row.state,
            row.attributes_id,
            row.context_id_bin.hex() if row.context_id_bin else None,
        ]
    )


def read_insertions(hass: HomeAssistant, entity_id: str, after: dict | None) -> InsertionPage:
    """Discover inserted rows independently of their observation timestamps."""
    from sqlalchemy import select

    from homeassistant.components.recorder import get_instance
    from homeassistant.components.recorder.db_schema import States
    from homeassistant.components.recorder.util import session_scope

    recorder = get_instance(hass)
    with session_scope(hass=hass, read_only=True) as session:
        metadata_id = recorder.states_meta_manager.get(entity_id, session, False)
        if metadata_id is None:
            return InsertionPage(None, None, False, after is not None)
        columns = (
            States.state_id,
            States.last_updated_ts,
            States.state,
            States.attributes_id,
            States.context_id_bin,
        )
        state_id = 0
        if after is not None:
            anchor = session.execute(
                select(*columns).where(
                    States.metadata_id == metadata_id, States.state_id == after["id"]
                )
            ).first()
            # Purge, reset or replacement must not make a stale native ID authoritative.
            if anchor is not None and insertion_identity(anchor) == after["identity"]:
                state_id = after["id"]
        rows = session.execute(
            select(*columns)
            .where(States.metadata_id == metadata_id, States.state_id > state_id)
            .order_by(States.state_id)
            .limit(PAGE_REPORTS + 1)
        ).all()
        selected = rows[:PAGE_REPORTS]
        last = selected[-1] if selected else None
        times = [
            int(datetime.fromtimestamp(row.last_updated_ts, UTC).timestamp() * 1000)
            for row in selected
            if row.last_updated_ts is not None
        ]
        return InsertionPage(
            {"id": last.state_id, "identity": insertion_identity(last)}
            if last is not None
            else after
            if state_id
            else None,
            min(times) if times else None,
            len(rows) > PAGE_REPORTS,
            after is not None and state_id == 0,
        )


def recorder_boundary(millis: int) -> float:
    """First raw float in the live capture millisecond bucket (datetime rounding).

    Recorder stores floats, while live identities/observedAt use datetime's rounded
    microseconds. Invert that same monotone conversion, rather than assuming that
    millis / 1000 is the boundary. Adjacent float bounds keep SQL pages disjoint.
    """
    low, high = millis / 1000 - 0.002, millis / 1000 + 0.002
    while math.nextafter(low, math.inf) < high:
        middle = low + (high - low) / 2
        if int(datetime.fromtimestamp(middle, UTC).timestamp() * 1000) < millis:
            low = middle
        else:
            high = middle
    return high


def datetime_boundary(at: datetime) -> float:
    low, high = at.timestamp() - 0.002, at.timestamp() + 0.002
    while math.nextafter(low, math.inf) < high:
        middle = low + (high - low) / 2
        if datetime.fromtimestamp(middle, UTC) < at:
            low = middle
        else:
            high = middle
    return high


def prefix_size(session, metadata_id: int, at: float, state_id: int) -> int:
    from sqlalchemy import func, select, tuple_

    from homeassistant.components.recorder.db_schema import States

    stamp = datetime.fromtimestamp(at, UTC)
    return session.scalar(
        select(func.count())
        .select_from(States)
        .where(
            States.metadata_id == metadata_id,
            States.last_updated_ts >= datetime_boundary(stamp),
            States.last_updated_ts < datetime_boundary(stamp + timedelta(microseconds=1)),
            tuple_(States.last_updated_ts, States.state_id) <= tuple_(at, state_id),
        )
    )


def bounded_statement(stmt, begin: float, finish: float, retained, limit: int):
    from homeassistant.components.recorder.db_schema import States

    return stmt + (
        lambda query: query.where(
            States.last_updated_ts >= begin,
            States.last_updated_ts < finish,
            retained,
        ).limit(limit)
    )


def read_page(
    hass: HomeAssistant,
    entity_id: str,
    start: int,
    end: int,
    after: dict | None = None,
    gaps: list[dict] | None = None,
) -> HistoryPage:
    """Read a bounded page, continuing coincident groups by native row identity."""
    from sqlalchemy import and_, func, or_, select, true, tuple_

    from homeassistant.components.recorder import get_instance
    from homeassistant.components.recorder.db_schema import States
    from homeassistant.components.recorder.history import (
        _generate_significant_states_with_session_stmt,
        _row_field_indices,
        _sorted_states_to_dict,
    )
    from homeassistant.components.recorder.util import execute_stmt_lambda_element, session_scope

    recorder = get_instance(hass)
    with session_scope(hass=hass, read_only=True) as session:
        metadata_id = recorder.states_meta_manager.get(entity_id, session, False)
        if metadata_id is None:
            return HistoryPage([], end)
        if after is not None:
            anchor = session.execute(
                select(
                    States.state_id,
                    States.last_updated_ts,
                    States.state,
                    States.attributes_id,
                    States.context_id_bin,
                ).where(States.metadata_id == metadata_id, States.state_id == after["id"])
            ).first()
            if (
                anchor is None
                or insertion_identity(anchor) != after["identity"]
                or anchor.last_updated_ts != after["at"]
            ):
                raise HistoryUnavailable("Recorder continuation unavailable")
            if prefix_size(session, metadata_id, after["at"], after["id"]) != after["prefixCount"]:
                raise HistoryUnavailable("Recorder occurrence prefix changed")
        stmt = _generate_significant_states_with_session_stmt(
            math.nextafter(recorder_boundary(start), -math.inf),
            recorder_boundary(end),
            metadata_id,
            [metadata_id],
            [],
            False,  # Include attribute-only changes and forced reports.
            False,  # Preserve units.
            False,  # No synthetic start-of-window state.
            None,
            recorder.database_engine.optimizer.slow_dependent_subquery,
        )
        stmt += lambda query: (
            query.add_columns(
                States.state_id,
                States.attributes_id,
                States.context_id_bin,
            )
            .order_by(None)
            .order_by(States.last_updated_ts, States.state_id)
        )
        if after is not None:
            after_at, after_id = after["at"], after["id"]
            stmt += lambda query: query.where(
                tuple_(States.last_updated_ts, States.state_id) > tuple_(after_at, after_id)
            )
        epoch = datetime(1970, 1, 1, tzinfo=UTC)
        lower, upper = recorder_boundary(start), recorder_boundary(end)
        bounds = sorted(
            (begin, finish)
            for gap in gaps or []
            if (finish := datetime_boundary(epoch + timedelta(microseconds=gap["untilMicros"])))
            > lower
            and (begin := datetime_boundary(epoch + timedelta(microseconds=gap["fromMicros"])))
            < upper
        )
        rows = []
        # Bound both expression depth and bind parameters, even on an epoch rewind.
        # Partition at exact gap boundaries, retaining one shared report-page budget.
        for offset in range(0, max(1, len(bounds)), GAPS_PER_QUERY):
            part = bounds[offset : offset + GAPS_PER_QUERY]
            begin = max(lower, bounds[offset][0]) if offset else lower
            following = offset + GAPS_PER_QUERY
            finish = bounds[following][0] if following < len(bounds) else upper
            retained = and_(
                true(),
                *(
                    or_(
                        States.last_updated_ts < gap_start,
                        States.last_updated_ts >= gap_end,
                    )
                    for gap_start, gap_end in part
                ),
            )
            limit = PAGE_REPORTS + 1 - len(rows)
            piece = bounded_statement(stmt, begin, finish, retained, limit)
            rows.extend(
                execute_stmt_lambda_element(
                    session, piece, None, datetime.fromtimestamp(end / 1000, UTC), orm_rows=False
                )
            )
            if len(rows) > PAGE_REPORTS:
                break
        selected = rows[:PAGE_REPORTS]
        groups = _sorted_states_to_dict(
            selected,
            None,
            [entity_id],
            {entity_id: metadata_id},
            minimal_response=False,
            compressed_state_format=True,
            no_attributes=False,
            field_indices=_row_field_indices(False, True, False),
        )
        raw = groups.get(entity_id, [])
        counts = {}
        first_at = (
            datetime.fromtimestamp(raw[0][COMPRESSED_STATE_LAST_UPDATED], UTC) if raw else None
        )
        if after is not None and first_at is not None:
            values = {
                row[COMPRESSED_STATE_STATE]
                for row in raw
                if datetime.fromtimestamp(row[COMPRESSED_STATE_LAST_UPDATED], UTC) == first_at
                and row[COMPRESSED_STATE_STATE] is not None
            }
            if values:
                counts = dict(
                    session.execute(
                        select(States.state, func.count())
                        .where(
                            States.metadata_id == metadata_id,
                            States.last_updated_ts >= datetime_boundary(first_at),
                            States.last_updated_ts
                            < datetime_boundary(first_at + timedelta(microseconds=1)),
                            tuple_(States.last_updated_ts, States.state_id)
                            < tuple_(selected[0].last_updated_ts, selected[0].state_id),
                            States.state.in_(values),
                        )
                        .group_by(States.state)
                    ).all()
                )
        next_position = None
        if len(rows) > PAGE_REPORTS:
            following = datetime.fromtimestamp(rows[-1].last_updated_ts, UTC)
            last = selected[-1]
            last_at = datetime.fromtimestamp(last.last_updated_ts, UTC)
            end = min(end, int(following.timestamp() * 1000))
            if int(last_at.timestamp() * 1000) == end:
                next_position = {
                    "id": last.state_id,
                    "at": last.last_updated_ts,
                    "identity": insertion_identity(last),
                    "prefixCount": prefix_size(
                        session, metadata_id, last.last_updated_ts, last.state_id
                    ),
                }
    states = []
    occurrences = []
    previous_at = first_at
    for row in raw:
        # Unlike LazyState, compressed conversion preserves NULL tombstones vs
        # a genuine empty string. unknown/unavailable/empty strings are reports.
        if row[COMPRESSED_STATE_STATE] is None:
            continue
        at = datetime.fromtimestamp(row[COMPRESSED_STATE_LAST_UPDATED], UTC)
        if at != previous_at:
            counts = {}
            previous_at = at
        value = row[COMPRESSED_STATE_STATE]
        occurrences.append(counts.get(value, 0))
        counts[value] = counts.get(value, 0) + 1
        states.append(
            State(
                entity_id,
                value,
                row[COMPRESSED_STATE_ATTRIBUTES],
                last_updated=at,
            )
        )
    return HistoryPage(states, end, next_position, occurrences)
