# Account MQTT prototype (local proof only)

This branch has an account-MQTT input that feeds the Bridge's existing
controller decoder. The TLS proxy remains the default. Cloud MQTT is an
alternative Home Assistant setup option for PS5 devices. The account mode
supports controller-confirmed `setConfigField`, `setConfigFile` and `setOutlet`
commands; other writes remain unsupported. Device control can be turned off in
the Bridge integration settings.

The probe script can reuse the saved credentials and PS5 device list from an
existing `spider_farmer` test entry. Keep `.storage/core.config_entries` private;
never commit it or paste its contents into an issue.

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

Install this fork's `custom_components/sf`. Add **Spider Farmer Bridge** in
Settings → Devices & Services, choose **Cloud MQTT (email login)** and enter the
email address and one-time code. The Bridge stores its own account session in
Home Assistant's private config entry and does not open a TLS proxy listener.
App outlet names are refreshed every five minutes via REST. If the token is
replaced, a notification requests reauthentication; MQTT remains connected.
Existing prototype installations that used the earlier integration continue
to work; choose **Configure → Sign in to Spider Farmer** to move the existing
Bridge entry to its own account session while preserving its devices and options.

The cloud mode currently supports PS5 devices. Broader device support and full
command coverage are later work. The vendor may replace a phone-app session
when a new login is performed, and vice versa.
