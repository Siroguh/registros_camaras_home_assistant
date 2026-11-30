"""Authenticated HA API for immutable report pages and durable evaluation ACKs."""

import json

from aiohttp import web
import probatio as vol

from homeassistant.components.http import HomeAssistantView
from homeassistant.config_entries import ConfigEntryState
from homeassistant.core import HomeAssistant
from homeassistant.exceptions import HomeAssistantError

from .const import CONF_CENTRE_ID, DOMAIN
from .report_feed import FeedConflict, ReportFeed

TOKEN = vol.All(str, vol.Length(min=1, max=200))


def integer(value):
    if type(value) is not int:
        raise vol.Invalid("Expected integer")
    return value


CURSOR = vol.Schema(
    {
        vol.Required("epoch"): TOKEN,
        vol.Required("offset"): vol.All(integer, vol.Range(min=0, max=9007199254740991)),
    }
)
INSTANT = vol.All(integer, vol.Range(min=0, max=8_640_000_000_000_000))
HISTORY_POSITION = vol.Schema(
    {vol.Required("observedAt"): INSTANT, vol.Required("sourceEventId"): TOKEN}
)
SCHEMAS = {
    "reserve": vol.Schema(
        {
            vol.Required("requestId"): TOKEN,
            vol.Required("after"): vol.Any(None, CURSOR),
            vol.Required("limit"): vol.All(integer, vol.Range(min=1, max=1000)),
        }
    ),
    "read": vol.Schema({vol.Required("pageId"): TOKEN}),
    "ack": vol.Schema({vol.Required("pageId"): TOKEN, vol.Required("through"): CURSOR}),
    "history": vol.Schema(
        {
            vol.Required("assignmentId"): TOKEN,
            vol.Required("through"): CURSOR,
            vol.Required("from"): INSTANT,
            vol.Required("until"): INSTANT,
            vol.Required("after"): vol.Any(None, HISTORY_POSITION),
            vol.Required("limit"): vol.All(integer, vol.Range(min=1, max=1000)),
        }
    ),
}


class MonitorView(HomeAssistantView):
    url = "/api/registros_camaras/monitor/{source_id}/{operation}"
    name = "api:registros_camaras:monitor"
    requires_auth = True

    def __init__(self, hass: HomeAssistant) -> None:
        self.hass = hass

    def feed(self, source_id: str) -> ReportFeed:
        entries = [
            entry
            for entry in self.hass.config_entries.async_entries(DOMAIN)
            if entry.data[CONF_CENTRE_ID] == source_id
        ]
        if len(entries) != 1 or entries[0].state is not ConfigEntryState.LOADED:
            raise web.HTTPServiceUnavailable
        return entries[0].runtime_data.updates.feed

    async def post(self, request: web.Request, source_id: str, operation: str) -> web.Response:
        user = request.get("hass_user")
        if user is None or not user.is_admin:
            raise web.HTTPForbidden
        if operation not in SCHEMAS:
            raise web.HTTPNotFound
        raw = bytearray()
        async for chunk in request.content.iter_chunked(8192):
            raw.extend(chunk)
            if len(raw) > 8192:
                raise web.HTTPRequestEntityTooLarge(max_size=8192, actual_size=len(raw))
        try:
            body = SCHEMAS[operation](json.loads(raw))
        except (ValueError, vol.Invalid) as err:
            raise web.HTTPBadRequest from err
        feed = self.feed(source_id)
        try:
            match operation:
                case "reserve":
                    result = await feed.reserve(body["requestId"], body["after"], body["limit"])
                case "read":
                    result = await feed.read(body["pageId"])
                case "ack":
                    result = await feed.acknowledge(body["pageId"], body["through"])
                case "history":
                    result = await feed.history(
                        body["assignmentId"],
                        body["through"],
                        body["from"],
                        body["until"],
                        body["after"],
                        body["limit"],
                    )
        except FeedConflict:
            return self.json(
                {"error": "source_conflict"}, status_code=409, headers={"Cache-Control": "no-store"}
            )
        except HomeAssistantError, OSError:
            return self.json(
                {"error": "source_unavailable"},
                status_code=503,
                headers={"Cache-Control": "no-store"},
            )
        return self.json(result, headers={"Cache-Control": "no-store"})
