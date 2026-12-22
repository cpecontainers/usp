//! The app as a Controller: reading and changing the gateway's own data
//! model through the Broker.
//!
//! The Broker listens for this on its agent socket, which a gateway has
//! to mount into the app's container beside the controller socket a
//! Service uses. Not every gateway has one, and what a client may read
//! or write there is the gateway's decision: expect a path to be refused.
//!
//! One request at a time, each answered before the next is sent.

use crate::pb::{self, Value, Writer};
use crate::{first_socket, message, record, uds};
use std::fmt;
use std::io;
use std::os::unix::net::UnixStream;
use std::time::Duration;

/// Where a Broker's socket for clients is found: the path TR-369
/// recommends on the host, and where app runtimes mount it.
pub const AGENT_SOCKETS: [&str; 2] = [
    "/var/run/usp/broker_agent_path",
    "/run/usp/broker_agent_path",
];

const ERROR: u64 = 0;
const GET: u64 = 1;
const SET: u64 = 4;
const OPERATE: u64 = 6;
const ADD: u64 = 8;
const DELETE: u64 = 10;

/// Frames read while waiting for one answer before giving up. The Broker
/// may send its own records in between; it does not send hundreds.
const MAX_FRAMES: usize = 64;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    /// The Broker refused the request, with a USP error code.
    Usp {
        code: u32,
        message: String,
    },
    /// The answer was not a USP message this client understands.
    Malformed,
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "{e}"),
            Error::Usp { code, message } => write!(f, "USP error {code}: {message}"),
            Error::Malformed => write!(f, "malformed USP message"),
        }
    }
}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Error {
        Error::Io(e)
    }
}

impl From<pb::Malformed> for Error {
    fn from(_: pb::Malformed) -> Error {
        Error::Malformed
    }
}

/// What a Get found for one requested path.
#[derive(Debug, PartialEq)]
pub struct Found {
    pub requested: String,
    /// The Broker's error for this path alone: unknown, or not permitted.
    pub error: Option<(u32, String)>,
    /// Full parameter paths and their values.
    pub params: Vec<(String, String)>,
}

pub struct Client {
    stream: UnixStream,
    endpoint: String,
    broker: String,
    next_id: u64,
}

impl Client {
    /// Connects to the Broker's agent socket: `socket`, or the first of
    /// [`AGENT_SOCKETS`] that exists. `endpoint` is this app's endpoint
    /// ID, with exactly two colons, such as `os::my-app`. `timeout`
    /// bounds every wait for the Broker.
    pub fn connect(
        socket: Option<&str>,
        endpoint: &str,
        timeout: Duration,
    ) -> Result<Client, Error> {
        let stream = UnixStream::connect(socket.unwrap_or_else(|| first_socket(&AGENT_SOCKETS)))?;
        Client::over(stream, endpoint, timeout)
    }

    fn over(mut stream: UnixStream, endpoint: &str, timeout: Duration) -> Result<Client, Error> {
        stream.set_read_timeout(Some(timeout))?;
        stream.set_write_timeout(Some(timeout))?;
        uds::send(&mut stream, &[(uds::HANDSHAKE, endpoint.as_bytes())])?;
        for _ in 0..MAX_FRAMES {
            let frame = uds::recv(&mut stream)?;
            if let Some((_, v)) = frame.iter().find(|(t, _)| *t == uds::HANDSHAKE) {
                let broker = String::from_utf8_lossy(v).into_owned();
                return Ok(Client {
                    stream,
                    endpoint: endpoint.to_string(),
                    broker,
                    next_id: 1,
                });
            }
            if let Some((_, v)) = frame.iter().find(|(t, _)| *t == uds::ERROR) {
                return Err(Error::Io(io::Error::other(
                    String::from_utf8_lossy(v).into_owned(),
                )));
            }
        }
        Err(Error::Malformed)
    }

    /// The Broker's endpoint ID, from its handshake.
    pub fn broker(&self) -> &str {
        &self.broker
    }

    /// Sends one request and returns the body of its response.
    fn call(&mut self, ty: u64, request: impl FnOnce(&mut Writer)) -> Result<Vec<u8>, Error> {
        let id = format!("{}-{}", self.endpoint, self.next_id);
        self.next_id += 1;
        let msg = message(&id, ty, |b| {
            b.msg(1, request);
        });
        let rec = record(&self.endpoint, &self.broker, &msg);
        uds::send(&mut self.stream, &[(uds::RECORD, &rec)])?;
        for _ in 0..MAX_FRAMES {
            for (t, v) in uds::recv(&mut self.stream)? {
                if t == uds::ERROR {
                    return Err(Error::Io(io::Error::other(
                        String::from_utf8_lossy(&v).into_owned(),
                    )));
                }
                if t != uds::RECORD {
                    continue;
                }
                let r = pb::fields(&v)?;
                // A record with no message is the Broker's connect record.
                let Some(nsc) = pb::get(&r, 7) else { continue };
                let nsc = pb::fields(nsc.bytes())?;
                let msg = pb::fields(pb::get(&nsc, 2).map(Value::bytes).unwrap_or(&[]))?;
                let header = pb::fields(pb::get(&msg, 1).map(Value::bytes).unwrap_or(&[]))?;
                if pb::get(&header, 1).map(Value::str) != Some(id.as_str()) {
                    continue;
                }
                let body = pb::fields(pb::get(&msg, 2).map(Value::bytes).unwrap_or(&[]))?;
                // Absent on the wire when it is ERROR, which is zero.
                let answer = pb::get(&header, 2).map(Value::uint).unwrap_or(ERROR);
                if answer == ERROR {
                    let e = pb::fields(pb::get(&body, 3).map(Value::bytes).unwrap_or(&[]))?;
                    return Err(failure(&e));
                }
                // Every response type is its request's type plus one.
                if answer != ty + 1 {
                    return Err(Error::Malformed);
                }
                return Ok(pb::get(&body, 2).ok_or(Error::Malformed)?.bytes().to_vec());
            }
        }
        Err(Error::Malformed)
    }

    /// Reads parameters. A path ending in `.` takes the whole object, and
    /// `*` stands for every instance of a table.
    pub fn get(&mut self, paths: &[&str]) -> Result<Vec<Found>, Error> {
        let resp = self.call(GET, |r| {
            r.msg(1, |g| {
                for p in paths {
                    g.str_item(1, p);
                }
            });
        })?;
        let resp = pb::fields(&resp)?;
        let get_resp = pb::fields(pb::get(&resp, 1).ok_or(Error::Malformed)?.bytes())?;
        let mut out = Vec::new();
        for rpr in pb::all(&get_resp, 1) {
            let rpr = pb::fields(rpr.bytes())?;
            let code = pb::get(&rpr, 2).map(Value::uint).unwrap_or(0) as u32;
            let mut params = Vec::new();
            for res in pb::all(&rpr, 4) {
                let res = pb::fields(res.bytes())?;
                let object = pb::get(&res, 1).map(Value::str).unwrap_or("");
                for (k, v) in pb::map(&res, 2) {
                    params.push((format!("{object}{k}"), v.to_string()));
                }
            }
            out.push(Found {
                requested: pb::get(&rpr, 1).map(Value::str).unwrap_or("").to_string(),
                error: (code != 0).then(|| {
                    (
                        code,
                        pb::get(&rpr, 3).map(Value::str).unwrap_or("").to_string(),
                    )
                }),
                params,
            });
        }
        Ok(out)
    }

    /// Sets parameters of one object, all or none.
    pub fn set(&mut self, object: &str, params: &[(&str, &str)]) -> Result<(), Error> {
        self.set_all(&[(object, params)])
    }

    /// Sets parameters of several objects in one message, all or none. A
    /// gateway applies one message as one change: a firewall rebuilt once,
    /// a service restarted once, however many objects it touches. Keep a
    /// message within one USP Service: some Brokers refuse all-or-nothing
    /// across two.
    pub fn set_all(&mut self, objects: &[(&str, &[(&str, &str)])]) -> Result<(), Error> {
        let resp = self.call(SET, |r| {
            r.msg(4, |s| {
                s.bool(1, false);
                for (object, params) in objects {
                    s.msg(2, |uo| settings(uo, object, params));
                }
            });
        })?;
        outcomes(&resp, 4).map(|_| ())
    }

    /// Adds a row to a table and returns its path, such as
    /// `Device.Hosts.AccessControl.3.`.
    pub fn add(&mut self, table: &str, params: &[(&str, &str)]) -> Result<String, Error> {
        Ok(self.add_all(&[(table, params)])?.remove(0))
    }

    /// Adds rows, to one table or several, in one message, all or none,
    /// and returns their paths in the order asked. As with
    /// [`Client::set_all`], one message is one change on the gateway.
    pub fn add_all(&mut self, rows: &[(&str, &[(&str, &str)])]) -> Result<Vec<String>, Error> {
        let resp = self.call(ADD, |r| {
            r.msg(5, |a| {
                a.bool(1, false);
                for (table, params) in rows {
                    a.msg(2, |co| settings(co, table, params));
                }
            });
        })?;
        let created = outcomes(&resp, 5)?
            .iter()
            .map(|success| {
                Ok(pb::get(&pb::fields(success)?, 1)
                    .map(Value::str)
                    .ok_or(Error::Malformed)?
                    .to_string())
            })
            .collect::<Result<Vec<_>, Error>>()?;
        if created.len() != rows.len() {
            return Err(Error::Malformed);
        }
        Ok(created)
    }

    /// Adds rows in one message, each on its own: the gateway creates the
    /// ones it can and refuses the others, and the result says which, in
    /// the order asked. For rows that stand alone, such as independent
    /// firewall rules: one message is one change on the gateway, and one
    /// row it cannot take does not cost the rest.
    pub fn add_each(
        &mut self,
        rows: &[(&str, &[(&str, &str)])],
    ) -> Result<Vec<Result<String, Error>>, Error> {
        let resp = self.call(ADD, |r| {
            r.msg(5, |a| {
                a.bool(1, true);
                for (table, params) in rows {
                    a.msg(2, |co| settings(co, table, params));
                }
            });
        })?;
        let resp = pb::fields(&resp)?;
        let body = pb::fields(pb::get(&resp, 5).ok_or(Error::Malformed)?.bytes())?;
        let mut out = Vec::new();
        for result in pb::all(&body, 1) {
            let result = pb::fields(result.bytes())?;
            let status = pb::fields(pb::get(&result, 2).ok_or(Error::Malformed)?.bytes())?;
            out.push(match pb::get(&status, 1) {
                Some(f) => Err(failure(&pb::fields(f.bytes())?)),
                None => {
                    let ok = pb::fields(pb::get(&status, 2).ok_or(Error::Malformed)?.bytes())?;
                    pb::get(&ok, 1)
                        .map(|v| v.str().to_string())
                        .ok_or(Error::Malformed)
                }
            });
        }
        if out.len() != rows.len() {
            return Err(Error::Malformed);
        }
        Ok(out)
    }

    /// Deletes rows and returns the paths that went.
    pub fn delete(&mut self, paths: &[&str]) -> Result<Vec<String>, Error> {
        let resp = self.call(DELETE, |r| {
            r.msg(6, |d| {
                d.bool(1, false);
                for p in paths {
                    d.str_item(2, p);
                }
            });
        })?;
        let mut gone = Vec::new();
        for success in outcomes(&resp, 6)? {
            gone.extend(pb::all(&pb::fields(&success)?, 1).map(|v| v.str().to_string()));
        }
        Ok(gone)
    }
}

impl Client {
    /// Runs a command, such as `Device.DHCPv4.Client.1.Renew()`, waits for
    /// its result and returns its output arguments. A command the gateway
    /// runs asynchronously returns no arguments here: only that it started.
    pub fn operate(
        &mut self,
        command: &str,
        args: &[(&str, &str)],
    ) -> Result<Vec<(String, String)>, Error> {
        let key = format!("{}-{}", self.endpoint, self.next_id);
        let resp = self.call(OPERATE, |r| {
            r.msg(7, |o| {
                o.str(1, command).str(2, &key).bool(3, true);
                for (k, v) in args {
                    o.entry(4, k, v);
                }
            });
        })?;
        let resp = pb::fields(&resp)?;
        let body = pb::fields(pb::get(&resp, 7).ok_or(Error::Malformed)?.bytes())?;
        let result = pb::fields(pb::get(&body, 1).ok_or(Error::Malformed)?.bytes())?;
        if let Some(f) = pb::get(&result, 4) {
            return Err(failure(&pb::fields(f.bytes())?));
        }
        Ok(match pb::get(&result, 3) {
            Some(out) => pb::map(&pb::fields(out.bytes())?, 1)
                .into_iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            None => Vec::new(),
        })
    }
}

/// An object path and its parameter settings, as Set and Add carry them.
fn settings(w: &mut Writer, object: &str, params: &[(&str, &str)]) {
    w.str(1, object);
    for (k, v) in params {
        w.msg(2, |ps| {
            ps.str(1, k).str(2, v).bool(3, true);
        });
    }
}

fn failure(e: &[(u32, Value<'_>)]) -> Error {
    Error::Usp {
        code: pb::get(e, 1).map(Value::uint).unwrap_or(0) as u32,
        message: pb::get(e, 2).map(Value::str).unwrap_or("").to_string(),
    }
}

/// The success part of every result of a Set, Add or Delete response,
/// in order, or the first failure. `field` is the response's number in
/// `Response`.
fn outcomes(resp: &[u8], field: u32) -> Result<Vec<Vec<u8>>, Error> {
    let resp = pb::fields(resp)?;
    let body = pb::fields(pb::get(&resp, field).ok_or(Error::Malformed)?.bytes())?;
    let mut out = Vec::new();
    for result in pb::all(&body, 1) {
        let result = pb::fields(result.bytes())?;
        let status = pb::fields(pb::get(&result, 2).ok_or(Error::Malformed)?.bytes())?;
        if let Some(f) = pb::get(&status, 1) {
            return Err(failure(&pb::fields(f.bytes())?));
        }
        out.push(
            pb::get(&status, 2)
                .ok_or(Error::Malformed)?
                .bytes()
                .to_vec(),
        );
    }
    if out.is_empty() {
        return Err(Error::Malformed);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::thread;

    /// A Broker for one request: answers the handshake, sends a connect
    /// record as obuspa does, then answers the request it reads with
    /// `respond(request type, request body)`.
    fn broker(respond: impl FnOnce(u64, &[u8]) -> (u64, Vec<u8>) + Send + 'static) -> Client {
        let (ours, mut theirs) = UnixStream::pair().unwrap();
        thread::spawn(move || {
            let hello = uds::recv(&mut theirs).unwrap();
            assert_eq!(hello[0], (uds::HANDSHAKE, b"os::test".to_vec()));
            uds::send(&mut theirs, &[(uds::HANDSHAKE, b"os::broker")]).unwrap();
            let mut connect = Writer::default();
            connect
                .str(1, "1.3")
                .str(2, "os::test")
                .str(3, "os::broker");
            uds::send(&mut theirs, &[(uds::RECORD, &connect.buf)]).unwrap();
            let frame = uds::recv(&mut theirs).unwrap();
            let rec = pb::fields(&frame[0].1).unwrap();
            let nsc = pb::fields(pb::get(&rec, 7).unwrap().bytes()).unwrap();
            let msg = pb::fields(pb::get(&nsc, 2).unwrap().bytes()).unwrap();
            let header = pb::fields(pb::get(&msg, 1).unwrap().bytes()).unwrap();
            let id = pb::get(&header, 1).unwrap().str().to_string();
            let body = pb::fields(pb::get(&msg, 2).unwrap().bytes()).unwrap();
            let request = pb::get(&body, 1).unwrap().bytes();
            let (ty, answer) = respond(pb::get(&header, 2).unwrap().uint(), request);
            let mut m = Writer::default();
            m.msg(1, |h| {
                h.str(1, &id).uint(2, ty);
            })
            .bytes(2, &answer);
            uds::send(
                &mut theirs,
                &[(uds::RECORD, &record("os::broker", "os::test", &m.buf))],
            )
            .unwrap();
        });
        Client::over(ours, "os::test", Duration::from_secs(2)).unwrap()
    }

    /// A response body: `Body.response`, holding `field` built by `f`.
    fn response(field: u32, f: impl FnOnce(&mut Writer)) -> Vec<u8> {
        let mut w = Writer::default();
        w.msg(2, |r| {
            r.msg(field, f);
        });
        w.buf
    }

    #[test]
    fn get_returns_values_and_a_per_path_error() {
        let mut c = broker(|ty, request| {
            assert_eq!(ty, GET);
            let get =
                pb::fields(pb::get(&pb::fields(request).unwrap(), 1).unwrap().bytes()).unwrap();
            let paths: Vec<&str> = pb::all(&get, 1).map(Value::str).collect();
            assert_eq!(paths, ["Device.DeviceInfo.", "Device.Secret."]);
            let body = response(1, |g| {
                g.msg(1, |rpr| {
                    rpr.str(1, "Device.DeviceInfo.").msg(4, |res| {
                        res.str(1, "Device.DeviceInfo.")
                            .entry(2, "ModelName", "Gateway")
                            .entry(2, "UpTime", "118");
                    });
                });
                g.msg(1, |rpr| {
                    rpr.str(1, "Device.Secret.")
                        .fixed32(2, 7006)
                        .str(3, "permission denied");
                });
            });
            (GET + 1, body)
        });
        assert_eq!(c.broker(), "os::broker");
        let found = c.get(&["Device.DeviceInfo.", "Device.Secret."]).unwrap();
        assert_eq!(
            found[0].params,
            [
                (
                    "Device.DeviceInfo.ModelName".to_string(),
                    "Gateway".to_string()
                ),
                ("Device.DeviceInfo.UpTime".to_string(), "118".to_string())
            ]
        );
        assert_eq!(
            found[1].error,
            Some((7006, "permission denied".to_string()))
        );
        assert!(found[1].params.is_empty());
    }

    #[test]
    fn add_returns_the_new_row() {
        let mut c = broker(|ty, request| {
            assert_eq!(ty, ADD);
            let add =
                pb::fields(pb::get(&pb::fields(request).unwrap(), 5).unwrap().bytes()).unwrap();
            let create = pb::fields(pb::get(&add, 2).unwrap().bytes()).unwrap();
            assert_eq!(
                pb::get(&create, 1).unwrap().str(),
                "Device.Hosts.AccessControl."
            );
            let body = response(5, |a| {
                a.msg(1, |cor| {
                    cor.str(1, "Device.Hosts.AccessControl.").msg(2, |st| {
                        st.msg(2, |ok| {
                            ok.str(1, "Device.Hosts.AccessControl.3.");
                        });
                    });
                });
            });
            (ADD + 1, body)
        });
        let row = c
            .add(
                "Device.Hosts.AccessControl.",
                &[("PhysAddress", "02:00:00:00:00:01")],
            )
            .unwrap();
        assert_eq!(row, "Device.Hosts.AccessControl.3.");
    }

    #[test]
    fn a_refused_set_is_an_error_with_its_code() {
        let mut c = broker(|_, _| {
            let body = response(4, |s| {
                s.msg(1, |uor| {
                    uor.str(1, "Device.X.").msg(2, |st| {
                        st.msg(1, |f| {
                            f.fixed32(1, 7006).str(2, "permission denied");
                        });
                    });
                });
            });
            (SET + 1, body)
        });
        match c.set("Device.X.", &[("Enable", "true")]) {
            Err(Error::Usp {
                code: 7006,
                message,
            }) => assert_eq!(message, "permission denied"),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_usp_error_message_is_an_error() {
        let mut c = broker(|_, _| {
            let mut w = Writer::default();
            w.msg(3, |e| {
                e.fixed32(1, 7000).str(2, "message failed");
            });
            (ERROR, w.buf)
        });
        assert!(matches!(
            c.delete(&["Device.X.1."]),
            Err(Error::Usp { code: 7000, .. })
        ));
    }

    #[test]
    fn operate_runs_a_command_and_returns_its_output() {
        let mut c = broker(|ty, request| {
            assert_eq!(ty, OPERATE);
            let op =
                pb::fields(pb::get(&pb::fields(request).unwrap(), 7).unwrap().bytes()).unwrap();
            assert_eq!(
                pb::get(&op, 1).unwrap().str(),
                "Device.DHCPv4.Client.1.Renew()"
            );
            assert_eq!(pb::get(&op, 3).unwrap().uint(), 1);
            let body = response(7, |o| {
                o.msg(1, |res| {
                    res.str(1, "Device.DHCPv4.Client.1.Renew()").msg(3, |out| {
                        out.entry(1, "Status", "Done");
                    });
                });
            });
            (OPERATE + 1, body)
        });
        let out = c.operate("Device.DHCPv4.Client.1.Renew()", &[]).unwrap();
        assert_eq!(out, [("Status".to_string(), "Done".to_string())]);
    }

    #[test]
    fn a_failed_command_is_an_error_with_its_code() {
        let mut c = broker(|_, _| {
            let body = response(7, |o| {
                o.msg(1, |res| {
                    res.str(1, "Device.DHCPv4.Client.1.Renew()").msg(4, |f| {
                        f.fixed32(1, 7022).str(2, "command failure");
                    });
                });
            });
            (OPERATE + 1, body)
        });
        match c.operate("Device.DHCPv4.Client.1.Renew()", &[]) {
            Err(Error::Usp { code, .. }) => assert_eq!(code, 7022),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn add_all_sends_every_row_in_one_message_and_returns_them_in_order() {
        let mut c = broker(|ty, request| {
            assert_eq!(ty, ADD);
            let add =
                pb::fields(pb::get(&pb::fields(request).unwrap(), 5).unwrap().bytes()).unwrap();
            // allow_partial false, which the wire leaves out.
            assert!(pb::get(&add, 1).is_none_or(|v| v.uint() == 0));
            let tables: Vec<String> = pb::all(&add, 2)
                .map(|co| {
                    let co = pb::fields(co.bytes()).unwrap();
                    pb::get(&co, 1).unwrap().str().to_string()
                })
                .collect();
            assert_eq!(tables, ["Device.X.", "Device.Y."]);
            let body = response(5, |a| {
                for (req, made) in [("Device.X.", "Device.X.4."), ("Device.Y.", "Device.Y.1.")] {
                    a.msg(1, |cor| {
                        cor.str(1, req).msg(2, |st| {
                            st.msg(2, |ok| {
                                ok.str(1, made);
                            });
                        });
                    });
                }
            });
            (ADD + 1, body)
        });
        let made = c
            .add_all(&[("Device.X.", &[("Alias", "a")]), ("Device.Y.", &[])])
            .unwrap();
        assert_eq!(made, ["Device.X.4.", "Device.Y.1."]);
    }

    #[test]
    fn add_each_reports_every_row_on_its_own() {
        let mut c = broker(|ty, request| {
            assert_eq!(ty, ADD);
            let add =
                pb::fields(pb::get(&pb::fields(request).unwrap(), 5).unwrap().bytes()).unwrap();
            assert_eq!(pb::get(&add, 1).unwrap().uint(), 1, "allow_partial");
            let body = response(5, |a| {
                a.msg(1, |cor| {
                    cor.str(1, "Device.X.").msg(2, |st| {
                        st.msg(2, |ok| {
                            ok.str(1, "Device.X.7.");
                        });
                    });
                });
                a.msg(1, |cor| {
                    cor.str(1, "Device.X.").msg(2, |st| {
                        st.msg(1, |f| {
                            f.fixed32(1, 7004).str(2, "not in the schema");
                        });
                    });
                });
            });
            (ADD + 1, body)
        });
        let rows = c
            .add_each(&[("Device.X.", &[("A", "1")]), ("Device.X.", &[("B", "2")])])
            .unwrap();
        assert_eq!(rows[0].as_deref().unwrap(), "Device.X.7.");
        match &rows[1] {
            Err(Error::Usp { code, .. }) => assert_eq!(*code, 7004),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn set_all_fails_whole_on_any_failure() {
        let mut c = broker(|ty, request| {
            assert_eq!(ty, SET);
            let set =
                pb::fields(pb::get(&pb::fields(request).unwrap(), 4).unwrap().bytes()).unwrap();
            assert_eq!(pb::all(&set, 2).count(), 2);
            let body = response(4, |s| {
                s.msg(1, |r| {
                    r.str(1, "Device.X.1.").msg(2, |st| {
                        st.msg(2, |_| {});
                    });
                });
                s.msg(1, |r| {
                    r.str(1, "Device.X.2.").msg(2, |st| {
                        st.msg(1, |f| {
                            f.fixed32(1, 7012).str(2, "invalid value");
                        });
                    });
                });
            });
            (SET + 1, body)
        });
        match c.set_all(&[
            ("Device.X.1.", &[("A", "1")]),
            ("Device.X.2.", &[("A", "x")]),
        ]) {
            Err(Error::Usp { code, .. }) => assert_eq!(code, 7012),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn delete_returns_what_went() {
        let mut c = broker(|ty, _| {
            let body = response(6, |d| {
                d.msg(1, |dor| {
                    dor.str(1, "Device.X.*.").msg(2, |st| {
                        st.msg(2, |ok| {
                            ok.str_item(1, "Device.X.1.").str_item(1, "Device.X.2.");
                        });
                    });
                });
            });
            (ty + 1, body)
        });
        assert_eq!(
            c.delete(&["Device.X.*."]).unwrap(),
            ["Device.X.1.", "Device.X.2."]
        );
    }
}
