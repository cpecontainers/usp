# usp

TR-369 USP for an app that runs on a broadband gateway: a small Rust
library that talks to the gateway's USP Broker over its Unix domain
sockets. No dependencies, no generated code, about 1,500 lines.

It exists so that an app of a few hundred kilobytes can take part in a
gateway's data model. A generated protobuf codec and an async runtime
would cost more than such an app has.

A Broker listens on two sockets, and an app uses one or both.

## A Service: the app has objects of its own

The app registers an object on the Broker's controller socket.
Controllers then read it, set it and subscribe to its events through
the gateway's agent, as they do any other part of the data model.

```rust
use std::sync::{Arc, Mutex};
use usp::service::{self, Model, Param, Schema};

static SCHEMA: Schema = Schema {
    endpoint: "os::my-app",
    root: "Device.X_EXAMPLE-COM_MyApp.",
    data_model_uri: "urn:example-com:my-app-1-0-0",
    params: &[
        Param { name: "Interval", ty: usp::UNSIGNED_INT, writable: true },
        Param { name: "Count", ty: usp::UNSIGNED_INT, writable: false },
    ],
    events: &[("Tick!", &["Count"])],
    tables: &[],
};

struct State { interval: u64, count: u64 }

impl Model for State {
    fn values(&self) -> Vec<(&'static str, String)> {
        vec![("Interval", self.interval.to_string()), ("Count", self.count.to_string())]
    }
    fn set(&mut self, settings: &[(String, String)]) -> Result<(), (String, String)> {
        for (name, value) in settings {
            self.interval = value.parse().map_err(|_| (name.clone(), "not a number".to_string()))?;
        }
        Ok(())
    }
}

let state = Arc::new(Mutex::new(State { interval: 60, count: 0 }));
let service = service::start(&SCHEMA, state.clone(), None);
// ... later, from the app's own loop:
service.event("Tick!", &[("Count", "1".to_string())]);
```

The Service runs on a thread of its own, connects when the Broker's
socket appears and registers again whenever the Broker restarts.

It serves one object of parameters and events, and read-only tables
under it: give the schema a `Table` and the model's `rows` returns each
row with its instance number. A row keeps its number for as long as it
exists. Nothing is creatable, there are no commands and no search
expressions, and value changes are not notified.

## A client: the app reads or changes the gateway's data model

The app connects to the Broker's agent socket and acts as a Controller.

```rust
use std::time::Duration;
use usp::client::Client;

let mut gateway = Client::connect(None, "os::my-app", Duration::from_secs(5))?;
for found in gateway.get(&["Device.DeviceInfo.ModelName", "Device.Hosts.Host.*.HostName"])? {
    for (path, value) in found.params {
        println!("{path} = {value}");
    }
}
let row = gateway.add("Device.Hosts.AccessControl.", &[("PhysAddress", "02:00:00:00:00:01")])?;
gateway.delete(&[&row])?;
gateway.operate("Device.DHCPv4.Client.1.Renew()", &[])?;
```

`get`, `set`, `add`, `delete` and `operate`, one request at a time.
`operate` waits for the command's result; for a command the gateway runs
asynchronously that is only that it started. What a client
may read or write is the gateway's decision, so a path can come back
refused: a Get reports that per path, the others as an error with the
USP code.

## What a gateway has to provide

- The sockets, inside the app's container. TR-369 recommends
  `/var/run/usp/broker_controller_path` for Services and
  `/var/run/usp/broker_agent_path` for clients; app runtimes that mount
  them usually do so at `/run/usp/`. Both places are tried.
- Not every gateway has both. Of the two open firmwares this has run
  on, prplOS 5.2.1 offers both sockets, and an OpenWrt 24.10 build with
  the iopsys stack only the one for Services.

## Use it

Not on crates.io. Depend on a tag:

```toml
[dependencies]
usp = { git = "https://github.com/cpecontainers/usp", tag = "v0.3.0" }
```

## Where it has run

Against obuspa as the Broker, in the
[cpe-labs](https://github.com/ispx-limited/cpe-labs) harnesses, emulated:

- The Service, in
  [app-sample-usp-metrics](https://github.com/cpecontainers/app-sample-usp-metrics),
  on prplOS 5.2.1 and OpenWrt 24.10.8: registration, Get, Set and
  events to a subscription.
- The client, on prplOS 5.2.1: Get, and Add, Set and Delete of a row
  of `Device.Hosts.AccessControl.`, with a bad value refused as 7012 and
  an unknown path as 7026.
- The client's `operate`, in
  [app-sample-ipoe-health](https://github.com/cpecontainers/app-sample-ipoe-health),
  on RDK-B 2026Q1: `Device.DHCPv4.Client.1.Renew()` refused as not in
  that firmware's schema, returned as an error, and the app's fallback
  Set of the older `Renew` parameter accepted.

Nothing here has run against another Broker.

## Limitations

- Unix domain sockets only: no MQTT, WebSocket or STOMP. It is for an
  app beside the Broker, not for a Controller across a network.
- No end-to-end session context and no message segmentation, so a
  message has to fit one record.
- Field numbers follow `usp-msg-1-5.proto`. Records are sent as version
  1.3.
