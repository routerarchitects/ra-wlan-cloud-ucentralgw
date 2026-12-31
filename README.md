<p align="center">
  <img src="images/project/logo.svg" height="170" align="middle" alt="TIP OpenWiFi Logo" />
  &nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;&nbsp;
  <img src="images/project/mango-logo.png" height="90" align="middle" alt="Mango Cloud Logo" />
</p>

# OpenWiFi Gateway (OWGW) — Mango Cloud Controller Service

The OpenWiFi Gateway (OWGW) is the core device-controller service used by
[Mango Cloud](https://www.mangowifi.cloud/), Router Architects’ open-source
OpenLAN/OpenWiFi platform for managed Wi-Fi and connectivity operations.

OWGW is based on the Telecom Infra Project (TIP) OpenWiFi CloudSDK and manages
OpenWiFi access points, OpenLAN switches, and gateways using the uCentral
protocol.
To use the OWGW, you can either [build it from source](#building) or deploy the containerized version using [Docker](#docker).

## OWGW in the Mango Cloud Architecture
This service is part of [Mango Cloud](https://www.mangowifi.cloud/), Router Architects’ open-source platform built for ISPs, MSPs, Edge AI and IoT service providers.


```text
OpenWiFi APs ─────┐
                  │
OpenLAN Switches ─┼── uCentral ──> OWGW
                  │                  │
OpenLAN Gateways ─┘                  │
                                     ├── OWPROV
                                     ├── Analytics
                                     ├── Firmware
                                     ├── Topology
                                     └── Mango Cloud UI
```

Within Mango Cloud, **OWGW** acts as the core **Gateway / Controller Service** (backend node `owgw`).

Key integrations include:
* **Device Control Plane**: Handles secure WebSocket connections (defaulting to port `15002`) from OpenWiFi Access Points, OpenLAN Switches, and Gateways.
* **UI Orchestration**: Exposes a REST API on port `16002` and RTTY services on ports `5912` and `5913` for remote terminal management through `owgw-ui`.
* **Configuration Sync**: Receives computed configuration files from the Provisioning Service (`owprov`) and applies them to active devices.
* **Telemetry Pipeline**: Streams device logs, health checks, stats, and Wi-Fi scan results to the Analytics Service (`owanalytics`) and message broker (Kafka).

## OpenLAN and OpenWiFi

Mango Cloud uses OWGW as the device control plane for OpenLAN/OpenWiFi
deployments.

The service supports uCentral-based management of compatible:

- OpenWiFi access points
- OpenLAN switches (OLS)
- OpenLAN gateways (OLG)
- Residential and managed Wi-Fi CPE

This allows Mango Cloud to provide a common cloud operations layer across
multi-vendor Wi-Fi, LAN, and gateway infrastructure.

### Resources
* [Mango Cloud Website](https://www.mangowifi.cloud/)
* [Mango Cloud Deployment Guide](https://github.com/routerarchitects/mango-cloud-deployment)
* [Router Architects GitHub Organization](https://github.com/routerarchitects)

### Gateway Guides
* [Device Onboarding Overview](https://www.mangowifi.cloud/docs/operations/device-onboarding/onboarding-overview)
* [Device Operations & Commands](https://www.mangowifi.cloud/docs/operations/device-operations-owgw/device-actions-overview)
* [Telemetry & Monitoring](https://www.mangowifi.cloud/docs/operations/device-operations-owgw/telemetry-monitoring)

## Building
To build the microservice from source, please follow the instructions in [BUILDING.md](./BUILDING.md).

## Docker
To use the CloudSDK deployment, please follow the deployment guide in the [mango-cloud-deployment](https://github.com/routerarchitects/mango-cloud-deployment) repository.

#### Expected directory layout
From the directory where your cloned source is, you will need to create the `certs`, `logs`, and `uploads` directories.
```bash
mkdir certs
mkdir certs/cas
mkdir logs
mkdir uploads
```
You should now have the following layout:
```text
--+-- certs
  |   +--- cas
  +-- cmake
  +-- cmake-build
  +-- logs
  +-- src
  +-- test_scripts
  +-- openapi
  +-- uploads
  +-- owgw.properties
```

### Certificates
The OWGW uses a number of certificates to provide security. There are 3 types of certificates required for a normal deployment:
* A Server Certificate to secure the OWGW<->AP channel
* A REST API Certificate to secure the Northbound API
* Device Certificates

#### The `certs` directory
For all deployments, you will need the following `certs` directory, populated with the proper files.

```text
certs ---+--- root.pem
          +--- issuer.pem
          +--- websocket-cert.pem
          +--- websocket-key.pem
          +--- clientcas.pem
          +--- +cas
          |    +--- issuer.pem
          |    +--- root.pem
          +--- restapi-ca.pem
          +--- restapi-cert.pem
          +--- restapi-key.pem
```

#### DigiCert files
These are the files you should install on your OWGW and devices. For your OWGW, you will need to provide the following files in the directory above:
* `root.pem` is [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/certificates/root.pem).
* `issuer.pem` is [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/certificates/issuer.pem).
* `clientcas.pem` is [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/certificates/clientcas.pem).

#### OWGW Server certificate (must be obtained from TIP)
The gateway requires its own DigiCert certificate. Once obtained, you need to identify the `key` and the `certificate`, rename them `websocket-key.pem` and `websocket-cert.pem`, and copy them to your `certs` directory. These files must be obtained from TIP.

#### OWGW Server Certificate for REST API
The gateway requires a key/certificate/ca for the REST interface. You need to obtain or generate these files on your own. You may choose Let's Encrypt or any other Certificate Authority. Once you have these files, you need to rename them `restapi-key.pem`, `restapi-cert.pem`, and `restapi-ca.pem`. This will guarantee proper HTTPS in your browser and REST API. 

### OpenWiFi Device certificates
This may have already been done at the factory. If not, you will need to get the following in order to point your devices to use the OWGW:
* A DigiCert certificate that you will call `cert.pem`
* A DigiCert key that goes with that certificate. Please call this `key.pem`
* The DigiCert root certificate that you will find [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/certificates/root.pem). You must copy `root.pem` and rename it `cas.pem` on the device.
* A Device ID file called `dev-id` or similar.
* Copy all 4 files to the `/certificates` directory of the AP (requires firmware from Jun 15th or later).

You will need to upgrade your device to the latest firmware. Once updated, you will need to copy the 4 files mentioned above to the `/certificates` directory. Please remove all old keys or certificates from the `/etc/ucentral` directory (anything ending in `.pem`).

### Environment variables
The following environment variables should be set from the root directory of the service. They tell the OWGW process where to find the configuration and the root directory.
```bash
export OWGW_ROOT=`pwd`
export OWGW_CONFIG=`pwd`
```
You can run the shell script `set_env.sh` from the microservice root.

#### Bounded asynchronous logging

These process environment variables apply to asynchronous console, color-console
and file logging. Set them in the OWGW service environment before startup;
restart OWGW to change them. Synchronous or null logging does not use these
admission limits.

| Variable | Default | Accepted range | Meaning |
| --- | ---: | ---: | --- |
| `LOGGING_QUEUE_LIMIT` | 10000 | 1–1000000 | Maximum admitted messages (queued or in flight) |
| `LOGGING_QUEUE_BYTES_LIMIT` | 67108864 | 1–536870912 | Maximum accounted pending bytes |
| `LOGGING_MESSAGE_BYTES_LIMIT` | 16384 | 1–1048576 | Maximum accounted bytes per message; also capped by the queue byte limit |
| `LOGGING_VERBOSE_RATE_LIMIT` | 20000 | 1–1000000 | Maximum DEBUG/TRACE admissions per one-second rate window |

Values must be positive decimal integers. Invalid values fall back to the
defaults with a stderr warning. Count and byte budgets reserve approximately
20% for non-verbose messages and 10% for warning-or-higher priority. No severity
is guaranteed admission when the hard limits are exhausted. Oversized messages
are rejected; rejected messages are not retried. Accounted bytes include the
original source and message text, not formatting or allocation overhead.

The authenticated `GET /api/v1/system?command=resources` response includes a
`logging` object with process-lifetime counters for incoming, completed,
rejected and failed messages; rejection reasons and severities; pending slots
and bytes; approximate peak pending bytes; and configured limits. Completed
includes sink failures; rejected includes enqueue failures and closed-channel
admissions. These counters are independent samples, not a transactional
snapshot. They reset on process restart. Error, critical and fatal messages
that cannot be delivered attempt a truncated stderr fallback, at most once
per second across the process; additional fallback attempts are counted.
Fallback is best effort and can be affected by stderr backpressure.
Sink exceptions are contained so a failed log does not stop the asynchronous
worker or interrupt AP processing.

### OWGW Service Configuration
The configuration is kept in a file called `owgw.properties`. To understand the content of this file, please see [CONFIGURATION.md](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/CONFIGURATION.md).

### Running the OWGW
To run the OWGW, you must run the executable `owgw`. You can use several command line options to run as a daemon or specify the configuration file location.

### systemd: owgw.service
`owgw.service` is a skeleton to allow to run the OWGW in a systemd based operating system (i.e. Debian). You will need to modify slightly to reflect your environment.

### Default device configuration
By default, the devices will receive a built-in default configuration. This built-in default configuration is probably not what you need. So there are 2 options in order to specify your own default configuration:
* In the OWGW data directory, you can create a `default_config.json` file that contains your own personal configuration.
* Using the OWGW UI, on the left hand pane, there is a `configurations` choice. There you can do the same but apply it with more granularity to each device type you may be deploying.

### Command line options
The current implementation supports the following. If you use the built-in configuration file, you do not need to use any command-line options. However, you may decide to use the `--daemon` or `umask` options. 

```bash
./owgw --help
usage: owgw OPTIONS
An owgw gateway implementation for TIP.

--daemon        Run application as a daemon.
--umask=mask    Set the daemon's umask (octal, e.g. 027).
--pidfile=path  Write the process ID of the application to given file.
--help          display help information on command line arguments
--file=file     specify the configuration file
--debug         to run in debug, set to true
--logs=dir      specify the log directory and file (i.e. dir/file.log)
```

#### file
This allows you to point to another file without specifying the OWGW_CONFIG variable. The file name must end in `.properties`.
#### daemon
Run this as a UNIX service
#### pidfile
When running as a daemon, the pid of the running service will be set in the specified file
#### debug
Run the service in debug mode.
#### logs
Specify where logs should be kept. You must include an existing directory and a file name. For example `/var/ucentral/logs/log.0`.
#### umask
Set the umask for the running service.

## uCentral communication protocol
The communication protocol between the device and the OWGW is detailed in this [document](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/PROTOCOL.md).

## OpenAPI
The OWGW supports an OpenAPI REST based interface for management. You can find the [definition here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/openapi/owgw.yaml).
And here is [how to use it](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/OPENAPI.md)

## Using the API
In the `test_scripts` directory, you will find a series of scripts that will show you how to use the API with [curl](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/CLI.md).

## Firewall Considerations
Depending on your deployment, ensure that firewalls allow traffic on the following ports:

| Port | Service Type / Description | Configurable |
| :--- | :--- |:------------:|
| **15002** | Default WebSocket port for device connections | yes |
| **16002** | Public REST API Access for management UIs | yes |
| **17002** | Internal REST API Access for intra-microservice communication | yes |
| **16003** | File uploader server endpoint | yes |
| **16102** | Application Load Balancer (ALB) health check endpoint | yes |
| **5912** | RTTY server connection port | yes |
| **5913** | RTTY viewport service port | yes |

## Kafka topics
To read more about Kafka, follow the [document](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/KAFKA.md)

## Contributions
We need more contributors. Should you wish to contribute, please follow the [contributing](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/CONTRIBUTING.md) document.

## Pull Requests
Please create a branch with the Jira addressing the issue you are fixing or the feature you are implementing. Create a pull request from your branch into main. 

## Related Mango Cloud Services
Here is a list of additional OWSDK microservices:
| Name | Description | Link | OpenAPI |
| :--- | :--- | :---: | :---: |
| OWSEC | Security Service | [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralsec) | [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralsec/blob/main/openapi/owsec.yaml) |
| OWGW | Controller Service | [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw) | [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralgw/blob/main/openapi/owgw.yaml) |
| OWFMS | Firmware Management Service | [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralfms) | [here](https://github.com/routerarchitects/ra-wlan-cloud-ucentralfms/blob/main/openapi/owfms.yaml) |
| OWPROV | Provisioning Service | [here](https://github.com/routerarchitects/ra-wlan-cloud-owprov) | [here](https://github.com/routerarchitects/ra-wlan-cloud-owprov/blob/main/openapi/owprov.yaml) |
| OWANALYTICS | Analytics Service | [here](https://github.com/routerarchitects/ra-wlan-cloud-analytics) | [here](https://github.com/routerarchitects/ra-wlan-cloud-analytics/blob/main/openapi/owanalytics.yaml) |
| OWSUB | Subscriber Service | [here](https://github.com/routerarchitects/ra-wlan-cloud-userportal) | [here](https://github.com/routerarchitects/ra-wlan-cloud-userportal/blob/main/openapi/userportal.yaml) |
| NW-Topology | Network Topology Service | [here](https://github.com/routerarchitects/ra-openlan-nw-topology/tree/nt-service-align-openwifi) | [here](https://github.com/routerarchitects/ra-openlan-nw-topology/blob/nt-service-align-openwifi/openapi/nwtopology.yaml) |
