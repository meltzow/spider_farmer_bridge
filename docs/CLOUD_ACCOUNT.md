# Spider Farmer cloud account

The optional cloud transport connects a PS5 controller through the Spider Farmer
account's MQTT service. The existing TLS proxy remains available as a separate
mode. The cloud transport currently supports PS5 devices and the command methods
`setConfigField`, `setConfigFile`, and `setOutlet`.

## Set up

1. Add **Spider Farmer Bridge** in Home Assistant and choose **Cloud MQTT**.
2. Enter the account email address and then the one-time code sent by Spider Farmer.
3. Add the bundled Spider Farmer card to a dashboard and select the PS5.

On an existing cloud entry, select **Configure → Sign in to Spider Farmer** and
open the resulting reauthentication prompt. Earlier cloud entries that referenced
the separate `spider_farmer` integration remain supported; signing in migrates
that entry to its own account without changing the Bridge's entity IDs or options.

The account email, REST token, MQTT credentials, and device list are stored in
Home Assistant's private config entry. Do not share `.storage` or configuration
backups. The connection to the vendor MQTT service verifies its certificate and
hostname using the Bridge's bundled CA.

## Operation and limits

The Bridge polls the REST API for outlet names every five minutes and uses them
as default card labels. Explicit card names take precedence. If Spider Farmer
invalidates the REST session, a Home Assistant notification asks for sign-in;
MQTT monitoring and control use separate credentials and continue independently.
Signing in to the app can replace the REST session and vice versa.

Device control is enabled by default for the cloud mode and can be disabled in
the integration settings. Commands wait for a matching controller response;
a successful response is not proof of the physical outcome. Do not enable more
than one automation to control the same device without coordinating them.
The current account path is tested with PS5 firmware 3.14; other devices and
firmware versions need verification. Firmware installation is not supported.
