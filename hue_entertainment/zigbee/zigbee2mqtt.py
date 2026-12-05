"""
Zigbee2MQTT backend: Hue lights paired with Zigbee2MQTT instead of ZHA.

The Hue entertainment extension (``zigbee2mqtt_extension/hue-entertainment-bridge.mjs``, shipped
with this package) runs inside Zigbee2MQTT. It serves the subset of Ziggurat's websocket protocol
that :class:`ZigbeeEntertainmentSession` uses, so the session streams to the extension's URL
unchanged. On the same port, the extension lists the Hue lights with their current network
address over HTTP; this module reads that list.
"""

from __future__ import annotations

import asyncio
import ipaddress
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final
from urllib.parse import urlsplit

import aiohttp

from .ziggurat import ZigguratError

DEFAULT_PORT: Final[int] = 9999
EXTENSION_PATH: Final[Path] = (
    Path(__file__).parent / "zigbee2mqtt_extension" / "hue-entertainment-bridge.mjs"
)

REQUEST_TIMEOUT_S: Final[float] = 10.0
_IEEE_HEX_DIGITS: Final[int] = 16


@dataclass(frozen=True)
class Zigbee2MqttLight:
    """
    A Hue light as the Zigbee2MQTT extension lists it.

    :param ieee: IEEE address in the form the rest of the library uses,
        e.g. ``"00:17:88:01:0c:bf:17:c8"``.
    :param nwk: Current network (short) address.
    :param name: Friendly name in Zigbee2MQTT, or the IEEE address when it has none.
    :param model: Model id, e.g. ``"LST002"``; empty when unknown.
    :param entertainment: True when the light supports Zigbee entertainment streaming.
    """

    ieee: str
    nwk: int
    name: str
    model: str = ""
    entertainment: bool = False


def normalize_url(value: str) -> str:
    """
    Return the extension's websocket URL for what a user entered.

    A bare host or host:port gets the ``ws://`` scheme, and the default port when it has none.

    :param value: A host, host:port or ws(s):// URL.
    :raises ValueError: When no host or a bad port is read from the value.
    """
    text = value.strip()
    if "://" not in text:
        text = f"ws://[{text}]" if _is_ipv6(text) else f"ws://{text}"
    parts = urlsplit(text)
    try:
        port = parts.port
    except ValueError:
        port = None
        parts = parts._replace(netloc="")
    if parts.scheme not in ("ws", "wss") or not parts.hostname:
        msg = f"Not a websocket address: {value}"
        raise ValueError(msg)
    if port is None:
        host = f"[{parts.hostname}]" if ":" in parts.hostname else parts.hostname
        parts = parts._replace(netloc=f"{host}:{DEFAULT_PORT}")
    return parts._replace(path="", query="", fragment="").geturl()


async def list_lights(
    url: str,
    *,
    session: aiohttp.ClientSession | None = None,
    timeout: float = REQUEST_TIMEOUT_S,
) -> list[Zigbee2MqttLight]:
    """
    Return the Hue lights the Zigbee2MQTT extension lists, sorted by name.

    Lights without Zigbee entertainment support are included, with ``entertainment`` False.
    Malformed entries are skipped.

    :param url: Websocket URL of the extension, as :func:`normalize_url` returns it.
    :param session: aiohttp session to use; a temporary one is created when omitted.
    :param timeout: Seconds to wait for the list.
    :raises ZigguratError: When the extension can not be reached or answers garbage.
    """
    devices_url = _devices_url(url)
    try:
        async with asyncio.timeout(timeout):
            if session is None:
                async with aiohttp.ClientSession() as own_session:
                    payload = await _fetch(own_session, devices_url)
            else:
                payload = await _fetch(session, devices_url)
    except (aiohttp.ClientError, OSError, TimeoutError, ValueError) as err:
        msg = f"Cannot read the lights from the Zigbee2MQTT extension at {url}: "
        msg += str(err) or type(err).__name__
        raise ZigguratError(msg) from err
    if not isinstance(payload, list):
        msg = f"Unexpected answer from the Zigbee2MQTT extension at {url}"
        raise ZigguratError(msg)
    lights = [light for item in payload if (light := _parse_light(item)) is not None]
    return sorted(lights, key=lambda light: light.name.casefold())


def extension_source() -> str:
    """Return the source of the Zigbee2MQTT extension, to install or offer for download."""
    return EXTENSION_PATH.read_text(encoding="utf-8")


async def _fetch(session: aiohttp.ClientSession, devices_url: str) -> Any:
    """Return the decoded JSON body of the extension's lamp list."""
    async with session.get(devices_url) as response:
        response.raise_for_status()
        return await response.json(content_type=None)


def _devices_url(url: str) -> str:
    """Return the HTTP address of the extension's lamp list for its websocket URL."""
    parts = urlsplit(url)
    scheme = "https" if parts.scheme == "wss" else "http"
    return parts._replace(scheme=scheme, path="/devices", query="", fragment="").geturl()


def _parse_light(item: Any) -> Zigbee2MqttLight | None:
    """Return a listed light, or None when the entry is malformed."""
    if not isinstance(item, dict):
        return None
    ieee = _format_ieee(item.get("ieee"))
    nwk = item.get("nwk")
    if ieee is None or not isinstance(nwk, int) or isinstance(nwk, bool):
        return None
    return Zigbee2MqttLight(
        ieee=ieee,
        nwk=nwk,
        name=str(item.get("name") or ieee),
        model=str(item.get("model") or ""),
        entertainment=bool(item.get("entertainment")),
    )


def _is_ipv6(text: str) -> bool:
    """Return True for a bare IPv6 address, which needs brackets in a URL."""
    try:
        ipaddress.IPv6Address(text)
    except ValueError:
        return False
    return True


def _format_ieee(value: Any) -> str | None:
    """Return Zigbee2MQTT's ``"0x0017880108d2375c"`` as ``"00:17:88:01:08:d2:37:5c"``, or None."""
    if not isinstance(value, str):
        return None
    digits = value.lower().removeprefix("0x").replace(":", "")
    if len(digits) != _IEEE_HEX_DIGITS or any(char not in "0123456789abcdef" for char in digits):
        return None
    return ":".join(digits[i : i + 2] for i in range(0, _IEEE_HEX_DIGITS, 2))
