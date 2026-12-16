# uCentral Gateway

The gateway manages device connections and sends commands to devices.

## Language

**Online-only Firmware Upgrade**:
A firmware upgrade request that requires immediate dispatch to a connected device. The caller owns any decision to wait for the device to reconnect and submit a new request.

**Scheduled Firmware Upgrade**:
A firmware upgrade request that the gateway holds until the requested time and dispatches when the device is available. While it is pending, it takes precedence over an **Online-only Firmware Upgrade** for the same device.
