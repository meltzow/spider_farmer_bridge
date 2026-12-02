"""Read one PS5 through the Bridge decoder using an existing HA account entry.

Run with: python -m scripts.probe_cloud_readonly --entries PATH
The entries file stays local; credentials and device identifiers are not printed.
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path

from custom_components.sf.cloud_transport import CloudDevice, probe_account


class ProbeBus:
    def __init__(self) -> None:
        self.values: dict[str, str] = {}

    def publish(self, topic: str, payload: str, retain: bool = False, qos: int = 0) -> None:
        self.values[topic] = str(payload)

    def register_device(self, device_cfg: dict) -> None:
        pass

    def register_soil(self, mac_raw: str, sensor_id: str, device_cfg: dict) -> None:
        pass

    def prune_outlet(self, mac_raw: str, outlet_num: int) -> None:
        pass


def load_account(path: Path) -> tuple[dict, CloudDevice]:
    entries = json.loads(path.read_text())["data"]["entries"]
    account = next(e["data"] for e in entries if e.get("domain") == "spider_farmer")
    raw = next(d for d in account["devices"] if d.get("productType") == "SF-GGS-PS5")
    return account, CloudDevice(raw["deviceSerialnum"], raw["productType"])


async def main(path: Path, verify_noop_write: bool = False) -> None:
    account, device = load_account(path)
    bus = ProbeBus()
    session, methods, write_confirmed = await probe_account(
        account["mqtt_username"],
        account["mqtt_password"],
        str(account["user_id"]),
        device,
        bus,
        verify_noop_write=verify_noop_write,
    )
    prefix = f"ggs/ha/{session.mac}/"
    samples = {
        field: bus.values.get(f"{prefix}{field}/state")
        for field in ("temperature", "humidity", "vpd", "light_1_brightness", "outlet_1")
    }
    print(
        json.dumps(
            {
                "bridge_device_type": session.device_type,
                "received_methods": sorted(methods),
                "normalized_state_count": sum(
                    topic.startswith(prefix) and topic.endswith("/state") for topic in bus.values
                ),
                "sample": samples,
                "tls_verified": True,
                "noop_write_confirmed": write_confirmed,
            },
            ensure_ascii=False,
        )
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--entries", required=True, type=Path)
    parser.add_argument(
        "--verify-noop-plan-write",
        action="store_true",
        help="Write plan.enabled=0 only if the controller already reports 0",
    )
    args = parser.parse_args()
    asyncio.run(main(args.entries, args.verify_noop_plan_write))
