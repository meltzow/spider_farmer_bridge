"""Home Assistant lifecycle for the account transport."""

import json

import pytest
from ha_compat import MockConfigEntry
from homeassistant.core import HomeAssistant

from custom_components.sf.cloud_transport import CloudDevice, CloudSession
from custom_components.sf.const import DATA_BUS, DATA_PROXY, DOMAIN


@pytest.fixture(autouse=True)
def auto_enable_custom_integrations(enable_custom_integrations):
    yield


async def test_cloud_setup_creates_ps5_entities_without_proxy_listener(
    hass: HomeAssistant, monkeypatch
):
    async def idle(*args):
        return None

    monkeypatch.setattr("custom_components.sf.cloud_transport.run_cloud_account", idle)
    monkeypatch.setattr("custom_components.sf.cloud_transport.refresh_cloud_outlet_names", idle)
    entry = MockConfigEntry(
        domain=DOMAIN,
        data={
            "transport": "cloud_account",
            "mqtt_username": "example",
            "mqtt_password": "example",
            "user_id": 42,
            "devices": [],
        },
        unique_id=DOMAIN,
    )
    entry.add_to_hass(hass)
    assert await hass.config_entries.async_setup(entry.entry_id)
    await hass.async_block_till_done()
    data = hass.data[DOMAIN][entry.entry_id]
    assert "server" not in data
    assert data[DATA_PROXY].allow_control is True

    dev = CloudDevice("AABBCCDDEEFF", "SF-GGS-PS5")
    session = CloudSession(dev, "42", data[DATA_BUS], None)
    payload = json.dumps({
        "method": "getDevSta", "pid": dev.serial, "code": 200,
        "data": {"sensor": {"temp": 23, "humi": 60},
                 "outlet": {f"O{n}": {"mOnOff": 0} for n in range(1, 6)}},
    }).encode()
    for _ in range(3):
        session.ingest(dev.up_topic, payload)
    if session.initial_poll_task:
        session.initial_poll_task.cancel()
    await hass.async_block_till_done()
    assert hass.states.get("sensor.sf_ac5_temperature").state == "23"
    assert hass.states.get("switch.sf_ac5_outlet_1") is not None
    assert await hass.config_entries.async_unload(entry.entry_id)
