"""Account login and migration use a separately stored Bridge session."""

import asyncio
from types import SimpleNamespace

from homeassistant import config_entries

from custom_components.sf.config_flow import SfBridgeConfigFlow
from custom_components.sf.sfcloud.exceptions import AuthError


class FakeApi:
    def __init__(self, _session):
        self.requested = None

    async def request_email_code(self, email):
        self.requested = email

    async def login(self, email, code):
        assert (email, code) == ("person@example.invalid", "123456")
        return SimpleNamespace(
            user_id=42, token="token", mqtt_username="mqtt-user", mqtt_password="mqtt-pass"
        )

    async def get_all_devices(self, user_id):
        assert user_id == 42
        raw = {"deviceSerialnum": "AABBCCDDEEFF", "productType": "SF-GGS-PS5"}
        return [SimpleNamespace(product_type="SF-GGS-PS5", serial=raw["deviceSerialnum"], raw=raw)]

    async def get_socket_names(self, serial, device_type):
        assert device_type == 5
        return {"chap1": "Lamp"}


def test_new_account_flow_requests_code_and_saves_bridge_session(monkeypatch):
    async def run():
        flow = SfBridgeConfigFlow()
        flow.hass = SimpleNamespace()
        monkeypatch.setattr("custom_components.sf.config_flow.async_get_clientsession", lambda _: None)
        monkeypatch.setattr("custom_components.sf.config_flow.SpiderFarmerApi", FakeApi)
        flow.context = {"source": "user"}
        result = await flow.async_step_cloud_account({"email": "person@example.invalid"})
        assert result["step_id"] == "cloud_code"
        result = await flow.async_step_cloud_code({"code": "123456"})
        assert result["type"] == "create_entry"
        assert result["data"]["user_id"] == 42
        assert result["data"]["outlet_names"]["AABBCCDDEEFF"] == {"O1": "Lamp"}
        assert "source_entry_id" not in result["data"]

    asyncio.run(run())


def test_reauth_migrates_existing_entry_and_keeps_old_names(monkeypatch):
    async def run():
        source = SimpleNamespace(data={"user_id": 42, "outlet_names": {"OLD": {"O1": "Old"}}})
        old = SimpleNamespace(data={"source_entry_id": "old"})
        flow = SfBridgeConfigFlow()
        flow.hass = SimpleNamespace(config_entries=SimpleNamespace(async_get_entry=lambda _: source))
        flow.context = {"source": config_entries.SOURCE_REAUTH}
        flow._email = "person@example.invalid"
        flow._api = FakeApi(None)
        monkeypatch.setattr(flow, "_get_reauth_entry", lambda: old)
        monkeypatch.setattr(flow, "async_update_reload_and_abort", lambda _entry, **kw: kw)
        result = await flow.async_step_cloud_code({"code": "123456"})
        assert result["data"]["outlet_names"]["OLD"] == {"O1": "Old"}
        assert "source_entry_id" not in result["data"]

    asyncio.run(run())


def test_invalid_code_leaves_existing_session_untouched():
    async def run():
        class InvalidApi(FakeApi):
            async def login(self, email, code):
                raise AuthError("bad_code", "Invalid code", "login")

        flow = SfBridgeConfigFlow()
        flow.context = {"source": config_entries.SOURCE_REAUTH}
        flow._email = "person@example.invalid"
        flow._api = InvalidApi(None)
        result = await flow.async_step_cloud_code({"code": "wrong"})
        assert result["type"] == "form"
        assert result["errors"] == {"base": "invalid_code"}

    asyncio.run(run())
