"""Experimental account MQTT input for the Bridge's existing decoder.

This module deliberately does not alter the proxy setup. It provides the
smallest reusable seam for testing account-authenticated controller frames.
"""

from __future__ import annotations

import json
import copy
import ssl
import uuid
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from .proxy.mitm_proxy import ProxySession, _process_publish

BROKER = "sf.mqtt.spider-farmer.com"
PORT = 8883
CA_FILE = Path(__file__).parent / "upstream_ca" / "upstream_ca.pem"
READ_METHODS = ("getDevSta", "getSysSta", "getConfigFile", "getGgsDev")


@dataclass(frozen=True, repr=False)
class CloudDevice:
    serial: str
    product_type: str

    @property
    def prefix(self) -> str:
        return self.product_type.replace("-", "/")

    @property
    def up_topic(self) -> str:
        return f"{self.prefix}/API/UP/{self.serial}"

    @property
    def down_topic(self) -> str:
        return f"{self.prefix}/API/DOWN/{self.serial}"


def verified_tls_context() -> ssl.SSLContext:
    """Use the same pinned upstream CA and hostname check as the proxy."""
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.check_hostname = True
    context.verify_mode = ssl.CERT_REQUIRED
    context.load_verify_locations(cafile=str(CA_FILE))
    return context


class CloudSession(ProxySession):
    """Reuse Bridge detection/state caches while sending via account MQTT."""

    def __init__(self, device: CloudDevice, uid: str, bus: Any, client: Any) -> None:
        super().__init__(device.serial, bus)
        self.device = device
        self.uid = uid
        self.down_topic_prefix = device.product_type.split("-")[-1]
        self._cloud_client = client

    @property
    def has_client(self) -> bool:
        return self._cloud_client is not None

    async def inject(self, payload: dict) -> None:
        """Prototype permits status reads only; no controller settings change."""
        if payload.get("method") not in READ_METHODS:
            raise PermissionError("Cloud transport prototype is read-only")
        await self._cloud_client.publish(self.device.down_topic, json.dumps(payload))

    async def request(self, method: str) -> None:
        if method not in READ_METHODS:
            raise ValueError(f"Unsupported read method: {method}")
        await self.inject(
            {
                "method": method,
                "msgId": str(uuid.uuid4().int % 10**12),
                "pid": self.device.serial,
                "uid": self.uid,
            }
        )

    def ingest(self, topic: str, payload: bytes) -> None:
        if topic != self.device.up_topic:
            return
        _process_publish(self, SimpleNamespace(topic=topic, message=payload), self.mqtt_client)

    async def send_disabled_plan_noop(self) -> dict:
        """One opt-in write proof: write 0 only when the plan is already off."""
        if self.plan_cfg.get("enabled") != 0:
            raise ValueError("No-op write requires an already disabled plan")
        from .proxy.command_handler import translate_command

        command = translate_command("plan_enabled", "OFF", self.mac_raw, self.uid)
        if command["params"] != {"keyPath": ["plan", "enabled"], "enabled": 0}:
            raise ValueError("Unexpected plan command shape")
        before = copy.deepcopy(self.plan_cfg)
        await self._cloud_client.publish(self.device.down_topic, json.dumps(command))
        return before


async def probe_account(
    username: str,
    password: str,
    uid: str,
    device: CloudDevice,
    bus: Any,
    *,
    read_deadline_seconds: float = 25,
    verify_noop_write: bool = False,
) -> tuple[CloudSession, set[str], bool]:
    """One-shot local proof: subscribe, poll, and feed the Bridge decoder."""
    import asyncio
    import aiomqtt

    methods: set[str] = set()
    config_requested = False
    write_sent = False
    write_ack = False
    before_plan: dict | None = None
    async with aiomqtt.Client(
        BROKER,
        PORT,
        username=username,
        password=password,
        identifier=f"sfbridge_probe_{uuid.uuid4().hex[:12]}",
        tls_context=verified_tls_context(),
    ) as client:
        session = CloudSession(device, uid, bus, client)
        await client.subscribe(device.up_topic)
        for _ in range(3):
            await session.request("getDevSta")
        async with asyncio.timeout(read_deadline_seconds):
            async for message in client.messages:
                session.ingest(message.topic.value, message.payload)
                try:
                    response = json.loads(message.payload)
                except (TypeError, ValueError):
                    continue
                if response.get("pid") != device.serial:
                    continue
                method = response.get("method")
                if method in READ_METHODS and response.get("code") in (200, "200"):
                    methods.add(method)
                if session.device_type and not config_requested:
                    await session.request("getConfigFile")
                    await session.request("getSysSta")
                    await session.request("getGgsDev")
                    config_requested = True
                if session.device_type and "getConfigFile" in methods and not verify_noop_write:
                    return session, methods, False
                if (
                    verify_noop_write
                    and not write_sent
                    and session.device_type
                    and method == "getConfigFile"
                    and response.get("code") in (200, "200")
                ):
                    before_plan = await session.send_disabled_plan_noop()
                    write_sent = True
                elif write_sent and not write_ack and method == "setConfigField":
                    if response.get("code") not in (200, "200"):
                        raise RuntimeError("Controller rejected the no-op plan write")
                    write_ack = True
                    await session.request("getConfigFile")
                elif write_ack and method == "getConfigFile":
                    current = ((response.get("data") or {}).get("configFile") or {}).get("plan")
                    if current != before_plan:
                        raise RuntimeError("Plan changed after the no-op write")
                    return session, methods, True
    raise TimeoutError("No classified device with configuration response")
