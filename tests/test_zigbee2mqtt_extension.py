"""
Contract tests: the library's Ziggurat client against the real Zigbee2MQTT extension.

The extension (arno0392/zigbee2mqtt-hue-entertainment, pinned in tests/zigbee2mqtt/package.json)
runs in Node under tests/zigbee2mqtt/harness.mjs, with a fake Zigbee2MQTT behind it. Skipped when
Node or the extension is missing: run ``npm ci --prefix tests/zigbee2mqtt`` first, or point
``HUE_Z2M_EXTENSION`` at a local copy of the extension file.
"""

from __future__ import annotations

import asyncio
import json
import os
import shutil
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pytest

from hue_entertainment.zigbee.frames import CLUSTER_ENTERTAINMENT, CLUSTER_ON_OFF, read_attributes
from hue_entertainment.zigbee.zigbee2mqtt import list_lights
from hue_entertainment.zigbee.ziggurat import (
    SEND_SUCCESS,
    DeviceJoined,
    ReceivedAps,
    ZigguratClient,
    ZigguratError,
)

from .fake_ziggurat import wait_until

if TYPE_CHECKING:
    from collections.abc import AsyncIterator

HARNESS_DIR = Path(__file__).parent / "zigbee2mqtt"
EXTENSION_PACKAGE = HARNESS_DIR / "node_modules" / "zigbee2mqtt-hue-entertainment"
EXTENSION = Path(
    os.environ.get("HUE_Z2M_EXTENSION") or EXTENSION_PACKAGE / "hue-entertainment-bridge.mjs"
)
NODE = shutil.which("node")

pytestmark = pytest.mark.skipif(
    NODE is None or not EXTENSION.is_file() or not (HARNESS_DIR / "node_modules" / "ws").is_dir(),
    reason="needs Node and `npm ci --prefix tests/zigbee2mqtt`",
)

STRIP_NWK = 0x1234  # Hue lamp with the entertainment cluster
WHITE_NWK = 0x2345  # Hue lamp without it
IKEA_NWK = 0x3456  # not a Hue device
STATUS_INVALID_REQUEST = 0x03
SEND_FAILED = 0xE9


class Extension:
    """The extension running in Node, with what its fake adapter was asked to send."""

    def __init__(self, process: asyncio.subprocess.Process, port: int) -> None:
        """Wrap a started harness process."""
        self.process = process
        self.url = f"ws://127.0.0.1:{port}"
        self.sent: list[dict[str, Any]] = []
        self._reader = asyncio.create_task(self._read())

    async def command(self, **command: Any) -> None:
        """Send one command to the harness."""
        assert self.process.stdin is not None
        self.process.stdin.write(json.dumps(command).encode() + b"\n")
        await self.process.stdin.drain()

    async def close(self) -> None:
        """Stop the extension and the harness."""
        assert self.process.stdin is not None
        self.process.stdin.close()
        await asyncio.wait_for(self.process.wait(), 5)
        self._reader.cancel()

    async def _read(self) -> None:
        assert self.process.stdout is not None
        async for line in self.process.stdout:
            self.sent.append(json.loads(line)["sent"])


@pytest.fixture(params=["zstack", "generic"])
async def extension(request: pytest.FixtureRequest) -> AsyncIterator[Extension]:
    """Run the extension on a Z-Stack or a generic adapter."""
    assert NODE is not None
    process = await asyncio.create_subprocess_exec(
        NODE,
        str(HARNESS_DIR / "harness.mjs"),
        str(EXTENSION),
        request.param,
        cwd=HARNESS_DIR,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL,
    )
    assert process.stdout is not None
    ready = json.loads(await asyncio.wait_for(process.stdout.readline(), 10))
    ext = Extension(process, ready["ready"])
    yield ext
    await ext.close()


async def test_lists_hue_lights(extension: Extension) -> None:
    """GET /devices lists the Hue lamps only, with their entertainment support."""
    lights = await list_lights(extension.url)
    assert [(light.name, light.nwk, light.entertainment) for light in lights] == [
        ("Strip", STRIP_NWK, True),
        ("White", WHITE_NWK, False),
    ]
    assert lights[0].ieee == "00:17:88:01:08:d2:37:5c"
    assert lights[0].model == "LST002"


async def test_unicast_reaches_the_adapter(extension: Extension) -> None:
    """A unicast to a Hue lamp goes to the adapter unchanged and is confirmed."""
    client = ZigguratClient(extension.url)
    await client.connect()
    try:
        asdu = read_attributes(7, [0x0000])
        send = await client.send_unicast(STRIP_NWK, CLUSTER_ON_OFF, asdu, aps_ack=True)
        assert await asyncio.wait_for(send.confirmed, 5) == SEND_SUCCESS
        assert send.acked is not None
        assert await asyncio.wait_for(send.acked, 5) == SEND_SUCCESS
    finally:
        await client.close()
    assert await wait_until(lambda: len(extension.sent) == 1)
    sent = extension.sent[0]
    assert (sent["nwk"], sent["endpoint"], sent["cluster"]) == (STRIP_NWK, 11, CLUSTER_ON_OFF)
    assert bytes.fromhex(sent["data"]) == asdu


async def test_failed_send_is_reported(extension: Extension) -> None:
    """A send the adapter can not deliver resolves as a failure, not as a success."""
    await extension.command(fail=True)
    client = ZigguratClient(extension.url)
    await client.connect()
    try:
        send = await client.send_unicast(
            STRIP_NWK, CLUSTER_ENTERTAINMENT, b"\x01\x02\x03", aps_ack=False
        )
        assert await asyncio.wait_for(send.confirmed, 5) == SEND_FAILED
    finally:
        await client.close()


@pytest.mark.parametrize("nwk", [IKEA_NWK, 0x7777])
async def test_refuses_other_devices(extension: Extension, nwk: int) -> None:
    """A unicast to a device that is not a Hue lamp is rejected and never sent."""
    client = ZigguratClient(extension.url)
    await client.connect()
    try:
        with pytest.raises(ZigguratError) as err:
            await client.send_unicast(nwk, CLUSTER_ON_OFF, b"\x00\x01\x00", aps_ack=False)
        assert err.value.status == STATUS_INVALID_REQUEST
        with pytest.raises(ZigguratError) as err:
            await client.send_unicast(
                STRIP_NWK, CLUSTER_ON_OFF, b"\x00\x01\x00", aps_ack=False, dst_ep=1
            )
        assert err.value.status == STATUS_INVALID_REQUEST
    finally:
        await client.close()
    assert extension.sent == []


async def test_forwards_frames_and_announces(extension: Extension) -> None:
    """Frames from Hue lamps and their announces reach the client's callbacks."""
    received: list[ReceivedAps] = []
    joined: list[DeviceJoined] = []
    client = ZigguratClient(extension.url, on_received=received.append, on_joined=joined.append)
    await client.connect()
    try:
        await extension.command(
            zcl={"nwk": IKEA_NWK, "cluster": CLUSTER_ON_OFF, "data": "180701", "lqi": 200}
        )
        await extension.command(
            zcl={"nwk": STRIP_NWK, "cluster": CLUSTER_ON_OFF, "data": "180701", "lqi": 200}
        )
        await extension.command(announce="0x0017880108d2375c")
        assert await wait_until(lambda: len(received) == 1 and len(joined) == 1)
    finally:
        await client.close()
    frame = received[0]
    assert (frame.source, frame.cluster, frame.src_ep, frame.lqi) == (
        STRIP_NWK,
        CLUSTER_ON_OFF,
        11,
        200,
    )
    assert frame.data == bytes.fromhex("180701")
    assert joined[0] == DeviceJoined(STRIP_NWK, "00:17:88:01:08:d2:37:5c", 0xFFFF)
