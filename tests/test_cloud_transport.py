"""Focused checks for the experimental account-MQTT transport seam."""

import asyncio
import json
from types import SimpleNamespace

import pytest

from custom_components.sf.cloud_transport import CloudDevice, CloudSession, cloud_outlet_card_options
from custom_components.sf import _find_cloud_source_entry


class FakeClient:
    def __init__(self) -> None:
        self.sent = []

    async def publish(self, topic, payload):
        self.sent.append((topic, json.loads(payload)))


def test_existing_login_is_found_via_public_entry_listing() -> None:
    source = SimpleNamespace(entry_id="source")

    class Entries:
        def async_entries(self, domain):
            assert domain == "spider_farmer"
            return [source]

    hass = SimpleNamespace(config_entries=Entries())
    assert _find_cloud_source_entry(hass, "source") is source
    assert _find_cloud_source_entry(hass, "missing") is None


def test_cloud_names_fill_card_defaults_without_overwriting_choices() -> None:
    options = {"outlet_name_ac5_2": "Custom", "custom_outlet_names": "0"}
    aliases = {"AA:BB:CC:DD:EE:FF": {"O1": "Lamp", "O2": "Fan"}}
    assert cloud_outlet_card_options(options, aliases, "aabbccddeeff", "ac5") == {
        "outlet_name_ac5_1": "Lamp",
        "outlet_name_ac5_2": "Custom",
        "custom_outlet_names": "0",
    }
    assert cloud_outlet_card_options({}, aliases, "aabbccddeeff", "ac5")["custom_outlet_names"] == "1"
    assert cloud_outlet_card_options({}, aliases, "other", "ac5") == {}


def make_session() -> tuple[CloudSession, FakeClient]:
    client = FakeClient()
    device = CloudDevice("AABBCCDDEEFF", "SF-GGS-PS5")
    return CloudSession(device, "42", object(), client), client


def test_cloud_session_reads_use_device_topic() -> None:
    session, client = make_session()
    asyncio.run(session.request("getDevSta"))
    topic, payload = client.sent[0]
    assert topic == "SF/GGS/PS5/API/DOWN/AABBCCDDEEFF"
    assert payload["method"] == "getDevSta"
    assert payload["uid"] == "42"


def test_accessory_discovery_uses_controller_method_spelling() -> None:
    session, client = make_session()
    asyncio.run(session.request("getGGSDev"))
    assert client.sent[0][1]["method"] == "getGGSDev"


def test_cloud_session_rejects_regular_writes() -> None:
    session, client = make_session()
    with pytest.raises(PermissionError, match="disabled"):
        asyncio.run(session.inject({"method": "setOutlet", "params": {"num": 1}}))
    assert client.sent == []


def test_cloud_write_waits_for_matching_controller_acknowledgement(monkeypatch) -> None:
    monkeypatch.setattr("custom_components.sf.cloud_transport._process_publish", lambda *a: None)

    async def run():
        session, client = make_session()
        session.mqtt_client = SimpleNamespace(proxy=SimpleNamespace(allow_control=True))
        session.schedule_confirm_for = lambda keypath: None
        session.schedule_devsta_poll = lambda: None
        command = {"method": "setConfigField", "msgId": "123", "params": {"keyPath": ["plan", "enabled"], "enabled": 0}}
        task = asyncio.create_task(session.inject(command))
        await asyncio.sleep(0)
        assert not task.done()
        assert client.sent[0][1] == command
        session.ingest(session.device.up_topic, json.dumps({
            "pid": session.device.serial, "msgId": "123", "method": "getDevSta", "code": 200,
        }).encode())
        assert not task.done()
        session.ingest(session.device.up_topic, json.dumps({
            "pid": session.device.serial, "msgId": "123", "method": "setConfigField", "code": 200,
        }).encode())
        await task
        assert not session._write_waiters

    asyncio.run(run())


def test_noop_plan_write_only_when_already_disabled() -> None:
    session, client = make_session()
    session.plan_cfg = {"enabled": 1, "stage": [{"stageId": 7}]}
    with pytest.raises(ValueError, match="already disabled"):
        asyncio.run(session.send_disabled_plan_noop())
    assert client.sent == []

    session.plan_cfg["enabled"] = 0
    before = asyncio.run(session.send_disabled_plan_noop())
    topic, command = client.sent[0]
    assert topic == "SF/GGS/PS5/API/DOWN/AABBCCDDEEFF"
    assert command["method"] == "setConfigField"
    assert command["params"] == {"keyPath": ["plan", "enabled"], "enabled": 0}
    assert before == {"enabled": 0, "stage": [{"stageId": 7}]}
