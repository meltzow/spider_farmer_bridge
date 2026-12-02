# Account MQTT prototype (local proof only)

This branch has a small account-MQTT input that feeds the Bridge's existing
controller decoder. It does not yet add a Home Assistant config-flow option or
replace the Bridge's TLS proxy. The default probe is read-only.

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

Next integration step: make the account MQTT connection a selectable Bridge
transport, with a native email-code login flow and a command sender shared by
the existing entity layer. The proxy mode must keep its current behavior.
