"""Account MQTT transport for the Bridge device decoder."""

from __future__ import annotations

import asyncio
import json
import logging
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
READ_METHODS = ("getDevSta", "getSysSta", "getConfigFile", "getGGSDev")
_LOGGER = logging.getLogger(__name__)


def cloud_outlet_card_options(options: dict, all_names: dict, mac: str, slot: str | None) -> dict:
    """Use account aliases as card defaults without replacing user choices."""
    result = dict(options)
    if not slot or not isinstance(all_names, dict):
        return result
    names = next(
        (v for k, v in all_names.items() if str(k).lower().replace(":", "") == mac),
        {},
    )
    if not isinstance(names, dict):
        return result
    found = False
    for number in range(1, 6):
        name = names.get(f"O{number}")
        if isinstance(name, str) and name.strip():
            result.setdefault(f"outlet_name_{slot}_{number}", name.strip())
            found = True
    if found:
        result.setdefault("custom_outlet_names", "1")
    return result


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
        self._write_waiters: dict[str, tuple[str, asyncio.Future]] = {}

    @property
    def has_client(self) -> bool:
        return self._cloud_client is not None

    async def inject(self, payload: dict) -> None:
        """Send reads and confirmed writes over the account connection."""
        if self._cloud_client is None:
            raise ConnectionError("Spider Farmer cloud MQTT is disconnected")
        method = str(payload.get("method", ""))
        if method.startswith("get"):
            await self._cloud_client.publish(self.device.down_topic, json.dumps(payload))
            return
        if not getattr(getattr(self.mqtt_client, "proxy", None), "allow_control", False):
            raise PermissionError("Device control is disabled")
        if method not in ("setConfigField", "setConfigFile", "setOutlet"):
            raise PermissionError("Command is not supported by the cloud transport")
        msg_id = str(payload.get("msgId") or "")
        if not msg_id or msg_id in self._write_waiters:
            raise ValueError("Missing or duplicate command ID")
        waiter = asyncio.get_running_loop().create_future()
        self._write_waiters[msg_id] = (method, waiter)
        try:
            await self._cloud_client.publish(self.device.down_topic, json.dumps(payload))
            async with asyncio.timeout(10):
                reply = await waiter
            if reply.get("code") not in (200, "200"):
                raise RuntimeError("Controller rejected the command")
        except Exception:
            self.schedule_configfile_confirm()
            raise
        finally:
            self._write_waiters.pop(msg_id, None)
        if method == "setConfigField":
            self.schedule_confirm_for((payload.get("params") or {}).get("keyPath"))
            self.schedule_devsta_poll()
        elif method == "setConfigFile":
            self.schedule_configfile_confirm()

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
        try:
            response = json.loads(payload)
            pending = self._write_waiters.get(str(response.get("msgId", "")))
            if pending is not None:
                expected_method, waiter = pending
                if (response.get("pid") == self.device.serial
                        and response.get("method") == expected_method and not waiter.done()):
                    waiter.set_result(response)
        except (ValueError, TypeError, AttributeError):
            pass
        _process_publish(self, SimpleNamespace(topic=topic, message=payload), self.mqtt_client)

async def run_cloud_account(bus: Any, proxy: Any, source_entry: Any) -> None:
    """Keep the Bridge bus fed from an existing HA account entry (PS5 only)."""
    import aiomqtt

    while True:
        sessions: dict[str, CloudSession] = {}
        poll_tasks: list[asyncio.Task] = []
        try:
            data = source_entry.data
            devices = [
                CloudDevice(raw["deviceSerialnum"], raw["productType"])
                for raw in data.get("devices", [])
                if raw.get("productType") == "SF-GGS-PS5"
            ]
            if not devices:
                raise ValueError("No PS5 in the selected Spider Farmer account")
            tls_context = await asyncio.to_thread(verified_tls_context)
            async with aiomqtt.Client(
                BROKER,
                PORT,
                username=data["mqtt_username"],
                password=data["mqtt_password"],
                identifier=f"sfbridge_ha_{uuid.uuid4().hex[:12]}",
                tls_context=tls_context,
            ) as client:
                for device in devices:
                    session = CloudSession(device, str(data["user_id"]), bus, client)
                    sessions[device.up_topic] = session
                    proxy._sessions[session.mac] = session
                    await client.subscribe(device.up_topic)
                poll_tasks = [
                    asyncio.create_task(proxy.config_poll_loop()),
                    asyncio.create_task(proxy.offline_sweep_loop()),
                ]
                for session in sessions.values():
                    for _ in range(3):
                        await session.request("getDevSta")
                configured: set[str] = set()
                online: set[str] = set()
                async for message in client.messages:
                    session = sessions.get(message.topic.value)
                    if session is None:
                        continue
                    try:
                        session.ingest(message.topic.value, message.payload)
                        if session.mac not in online:
                            session.publish_availability("online")
                            online.add(session.mac)
                        if session.device_type and session.mac not in configured:
                            for method in ("getConfigFile", "getSysSta", "getGGSDev"):
                                await session.request(method)
                            configured.add(session.mac)
                    except Exception:
                        _LOGGER.exception("Cloud MQTT frame processing failed")
        except asyncio.CancelledError:
            raise
        except Exception as err:
            _LOGGER.warning("Cloud MQTT disconnected: %s", type(err).__name__)
        finally:
            for task in poll_tasks:
                task.cancel()
            if poll_tasks:
                await asyncio.gather(*poll_tasks, return_exceptions=True)
            for session in sessions.values():
                session._cloud_client = None
                if session.initial_poll_task and not session.initial_poll_task.done():
                    session.initial_poll_task.cancel()
                for _, waiter in session._write_waiters.values():
                    if not waiter.done():
                        waiter.set_exception(ConnectionError("Spider Farmer cloud MQTT disconnected"))
                session.publish_availability("offline")
                proxy._sessions.pop(session.mac, None)
        await asyncio.sleep(10)


async def refresh_cloud_outlet_names(hass: Any, source_entry: Any) -> None:
    """Refresh app names periodically via the existing integration's REST session."""
    from homeassistant.components import persistent_notification

    notification_id = "sf_cloud_outlet_names_auth"
    while True:
        try:
            if source_entry.domain == "sf":
                from homeassistant.helpers.aiohttp_client import async_get_clientsession
                from .sfcloud.outlet_names import outlet_device_type, parse_outlet_names
                from .sfcloud.rest import SpiderFarmerApi

                data = source_entry.data
                api = SpiderFarmerApi(async_get_clientsession(hass), data.get("token"))
                names = dict(data.get("outlet_names") or {})
                for device in data.get("devices", []):
                    device_type = outlet_device_type(device.get("productType", ""))
                    if device_type is None:
                        continue
                    serial = device["deviceSerialnum"]
                    raw = await api.get_socket_names(serial, device_type)
                    if not isinstance(raw, dict):
                        raise ValueError("Invalid outlet-name response")
                    names[serial] = parse_outlet_names(raw)
                if names != data.get("outlet_names"):
                    hass.config_entries.async_update_entry(
                        source_entry, data={**data, "outlet_names": names}
                    )
                persistent_notification.async_dismiss(hass, notification_id)
                await asyncio.sleep(300)
                continue
            coordinator = getattr(source_entry, "runtime_data", None)
            if coordinator is None:
                await asyncio.sleep(15)
                continue
            for serial, device in coordinator.devices.items():
                if device.product_type != "SF-GGS-PS5":
                    continue
                async with coordinator._names_lock:
                    api, device_type = coordinator._names_api(serial)
                    raw = await api.get_socket_names(serial, device_type)
                    if not isinstance(raw, dict):
                        raise ValueError("Invalid outlet-name response")
                    from custom_components.spider_farmer.sfcloud.outlet_names import parse_outlet_names
                    names = parse_outlet_names(raw)
                    if names != coordinator.outlet_names.get(serial):
                        coordinator._store_names(serial, names)
            persistent_notification.async_dismiss(hass, notification_id)
        except asyncio.CancelledError:
            raise
        except Exception as err:
            if getattr(err, "code", None) == "102":
                persistent_notification.async_create(
                    hass,
                    "Spider Farmer hat die gespeicherte Kontoanmeldung ersetzt. "
                    "Melde das Spider-Farmer-Konto in den Bridge-Optionen erneut an, "
                    "damit Steckdosennamen automatisch aktualisiert werden. "
                    "Messwerte und Steuerung über MQTT bleiben unabhängig davon.",
                    title="Spider Farmer: Namen aktualisieren",
                    notification_id=notification_id,
                )
            else:
                _LOGGER.warning("Outlet name refresh failed: %s", type(err).__name__)
        await asyncio.sleep(300)
