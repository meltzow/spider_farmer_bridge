# Account MQTT prototype (local proof only)

This branch has an account-MQTT input that feeds the Bridge's existing
controller decoder. The TLS proxy remains the default. Cloud MQTT is an
alternative, read-only Home Assistant setup option for PS5 devices.

It reuses the saved credentials and PS5 device list from an existing
`spider_farmer` Home Assistant test entry. Keep that `.storage/core.config_entries`
file private; never commit it or paste its contents into an issue.

From the Bridge checkout, using a Python environment with Home Assistant and
`aiomqtt` installed:

```bash
python -m scripts.probe_cloud_readonly --entries /path/to/ha/.storage/core.config_entries
```

The probe makes a verified TLS connection to Spider Farmer's MQTT broker,
requests controller status/configuration, feeds the replies into the Bridge
decoder, and prints only a small result summary without account or device IDs.
It exits without changing device settings.

For a one-time MQTT write-path check, append `--verify-noop-plan-write`. That
option is restricted to a controller whose current planting plan is already
disabled. It sends `setConfigField ["plan", "enabled"] = 0` once, requires a
successful response, and confirms that a subsequent full plan read is
unchanged. It does **not** prove that an actual plan transition works.

## Home Assistant prototype

Install this fork's `custom_components/sf` alongside an already configured
`custom_components/spider_farmer` integration. Add **Spider Farmer Bridge** in
Settings → Devices & Services, choose **Cloud MQTT (existing Spider Farmer
login; read-only prototype)**, and select the existing account entry. The
Bridge stores only that entry's ID. It creates its normal native entities from
incoming controller frames and does not open a TLS proxy listener. Device
commands remain blocked, even if a service is called directly.

The cloud mode currently supports PS5 devices and depends on the existing
integration for login/reauthentication. Native email-code login, independent
account management, broader device support, and writes from HA are later work.
