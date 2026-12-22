//! A USP Service: objects of the app's own, registered with the gateway's
//! Broker and reached by Controllers through the gateway's agent.
//!
//! The app gives the Service either a [`Model`], one object of parameters
//! and events with read-only tables under it, or a [`Tree`]: any objects,
//! tables nested in tables, rows Controllers add and delete. There are no
//! commands, and value changes are not notified; object creation and
//! deletion are.
//!
//! As obuspa runs it: the Service sends its UDS handshake first (the
//! Broker answers only after), then Register. The Broker follows with
//! GetSupportedDM for the registered path, a Get of
//! `Device.LocalAgent.Subscription.` to sync subscriptions, and an Add
//! there for each Controller subscription that reaches this object.
//! Notifications are sent only against those subscriptions, with the
//! subscription's ID. A disconnect deregisters everything, so each
//! connection registers afresh and starts with no subscriptions. The
//! Broker refuses an Add before passing it on unless GetSupportedDM said
//! the table is creatable.

use crate::pb::{self, Value, Writer};
use crate::tree::{self, Added, Refusal, Tree};
use crate::{message, record, uds};
use sealed::Backend;
use std::io;
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

/// Where a Broker's socket for Services is found: the path TR-369
/// recommends on the host, and where app runtimes mount it.
const BROKER_SOCKETS: [&str; 2] = [
    "/var/run/usp/broker_controller_path",
    "/run/usp/broker_controller_path",
];
const SUBS: &str = "Device.LocalAgent.Subscription.";

// USP message types (usp-msg-1-5.proto, Header.MsgType).
const ERROR: u64 = 0;
const GET: u64 = 1;
const GET_RESP: u64 = 2;
const NOTIFY: u64 = 3;
const SET: u64 = 4;
const SET_RESP: u64 = 5;
const ADD: u64 = 8;
const ADD_RESP: u64 = 9;
const DELETE: u64 = 10;
const DELETE_RESP: u64 = 11;
const GET_SUPPORTED_DM: u64 = 12;
const GET_SUPPORTED_DM_RESP: u64 = 13;
const GET_INSTANCES: u64 = 14;
const GET_INSTANCES_RESP: u64 = 15;
const REGISTER: u64 = 19;
const REGISTER_RESP: u64 = 20;

// USP error codes.
const ERR_NOT_SUPPORTED: u32 = 7001;
const ERR_INVALID_VALUE: u32 = 7012;
const ERR_INVALID_PATH: u32 = 7026;

// GetSupportedDMResp: ObjAccessType and ParamAccessType.
const OBJ_READ_ONLY: u64 = 0;
const OBJ_ADD_DELETE: u64 = 1;
const PARAM_READ_ONLY: u64 = 0;
const PARAM_READ_WRITE: u64 = 1;
const PARAM_WRITE_ONLY: u64 = 2;

pub struct Param {
    pub name: &'static str,
    /// USP ParamValueType.
    pub ty: u8,
    pub writable: bool,
}

/// A read-only table under a [`Model`]'s object: `<root><name>.{i}.`, with
/// `<root><name>NumberOfEntries` beside it.
pub struct Table {
    /// The table's name, without dots.
    pub name: &'static str,
    /// The parameter whose value is unique to each row: the row's key.
    pub key: &'static str,
    pub params: &'static [Param],
}

/// What a [`Model`] registers: one object, its parameters and events, and
/// its tables.
pub struct Schema {
    /// UDS endpoint IDs carry exactly two colons (obuspa refuses others).
    pub endpoint: &'static str,
    /// The object's path, with its trailing dot.
    pub root: &'static str,
    pub data_model_uri: &'static str,
    pub params: &'static [Param],
    /// Event names, each with its trailing `!`, and their arguments.
    pub events: &'static [(&'static str, &'static [&'static str])],
    pub tables: &'static [Table],
}

/// The app's side of a one-object Service: current values, and what a
/// Set does.
pub trait Model: Send + 'static {
    /// Parameter names and values. A parameter with nothing to report is
    /// left out.
    fn values(&self) -> Vec<(&'static str, String)>;
    /// Applies every setting or none. The error names the parameter.
    fn set(&mut self, settings: &[(String, String)]) -> Result<(), (String, String)>;
    /// The rows of a table, each with its instance number. Controllers
    /// remember instance numbers, so a row keeps its number for as long as
    /// it exists and a number is not reused.
    fn rows(&self, _table: &str) -> Vec<(u32, Vec<(&'static str, String)>)> {
        Vec::new()
    }
}

/// One object as GetSupportedDM describes it.
pub struct Described {
    path: String,
    access: u64,
    multi: bool,
    params: Vec<(String, u64, u8)>,
    events: &'static [(&'static str, &'static [&'static str])],
    keys: &'static [&'static str],
}

/// The two kinds of objects a Service serves, kept out of the public API.
mod sealed {
    use super::{Added, Described, Refusal};

    /// What a Service serves: the app's objects behind one registered path.
    pub trait Backend: Send + Sync + 'static {
        fn endpoint(&self) -> &'static str;
        fn root(&self) -> &'static str;
        fn uri(&self) -> &'static str;
        /// Full paths and values of every parameter, each object's together.
        fn values(&self) -> Vec<(String, String)>;
        /// Every parameter path the schema defines, instance numbers as `{i}`.
        fn schema_params(&self) -> Vec<String>;
        fn describe(&self) -> Vec<Described>;
        /// Every row, with its unique keys and their values.
        fn instances(&self) -> Vec<(String, Vec<(&'static str, String)>)>;
        /// Returns, for each object path requested, the objects changed.
        fn set(
            &self,
            updates: &[(String, Vec<(String, String)>)],
        ) -> Result<Vec<Vec<String>>, Refusal>;
        fn add(&self, table: &str, settings: &[(String, String)]) -> Result<Added, Refusal>;
        fn delete(&self, path: &str) -> Result<Vec<String>, Refusal>;
    }
}

struct Flat<M: Model> {
    schema: &'static Schema,
    model: Arc<Mutex<M>>,
}

impl<M: Model> Backend for Flat<M> {
    fn endpoint(&self) -> &'static str {
        self.schema.endpoint
    }
    fn root(&self) -> &'static str {
        self.schema.root
    }
    fn uri(&self) -> &'static str {
        self.schema.data_model_uri
    }

    fn values(&self) -> Vec<(String, String)> {
        let root = self.schema.root;
        let model = self.model.lock().unwrap();
        let mut out: Vec<(String, String)> = model
            .values()
            .into_iter()
            .map(|(k, v)| (format!("{root}{k}"), v))
            .collect();
        for t in self.schema.tables {
            let rows = model.rows(t.name);
            out.push((
                format!("{root}{}NumberOfEntries", t.name),
                rows.len().to_string(),
            ));
            for (n, row) in rows {
                for (k, v) in row {
                    out.push((format!("{root}{}.{n}.{k}", t.name), v));
                }
            }
        }
        out
    }

    fn schema_params(&self) -> Vec<String> {
        let root = self.schema.root;
        let mut out: Vec<String> = self
            .schema
            .params
            .iter()
            .map(|p| format!("{root}{}", p.name))
            .collect();
        for t in self.schema.tables {
            out.push(format!("{root}{}NumberOfEntries", t.name));
            out.extend(
                t.params
                    .iter()
                    .map(|p| format!("{root}{}.{{i}}.{}", t.name, p.name)),
            );
        }
        out
    }

    fn describe(&self) -> Vec<Described> {
        let s = self.schema;
        let access = |w: bool| if w { PARAM_READ_WRITE } else { PARAM_READ_ONLY };
        let mut params: Vec<(String, u64, u8)> = s
            .params
            .iter()
            .map(|p| (p.name.to_string(), access(p.writable), p.ty))
            .collect();
        for t in s.tables {
            params.push((
                format!("{}NumberOfEntries", t.name),
                PARAM_READ_ONLY,
                crate::UNSIGNED_INT,
            ));
        }
        let mut out = vec![Described {
            path: s.root.to_string(),
            access: OBJ_READ_ONLY,
            multi: false,
            params,
            events: s.events,
            keys: &[],
        }];
        for t in s.tables {
            out.push(Described {
                path: format!("{}{}.{{i}}.", s.root, t.name),
                access: OBJ_READ_ONLY,
                multi: true,
                params: t
                    .params
                    .iter()
                    .map(|p| (p.name.to_string(), PARAM_READ_ONLY, p.ty))
                    .collect(),
                events: &[],
                keys: std::slice::from_ref(&t.key),
            });
        }
        out
    }

    fn instances(&self) -> Vec<(String, Vec<(&'static str, String)>)> {
        let root = self.schema.root;
        let model = self.model.lock().unwrap();
        let mut out = Vec::new();
        for t in self.schema.tables {
            for (n, row) in model.rows(t.name) {
                let key = row
                    .iter()
                    .find(|(k, _)| *k == t.key)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default();
                out.push((format!("{root}{}.{n}.", t.name), vec![(t.key, key)]));
            }
        }
        out
    }

    fn set(
        &self,
        updates: &[(String, Vec<(String, String)>)],
    ) -> Result<Vec<Vec<String>>, Refusal> {
        let root = self.schema.root;
        let mut all = Vec::new();
        for (obj, settings) in updates {
            if obj != root {
                return Err(Refusal::new(
                    obj,
                    tree::ERR_NO_OBJECT,
                    "object does not exist",
                ));
            }
            all.extend(settings.iter().cloned());
        }
        self.model
            .lock()
            .unwrap()
            .set(&all)
            .map_err(|(param, msg)| {
                Refusal::new(format!("{root}{param}"), ERR_INVALID_VALUE, msg)
            })?;
        Ok(updates.iter().map(|_| vec![root.to_string()]).collect())
    }

    fn add(&self, table: &str, _: &[(String, String)]) -> Result<Added, Refusal> {
        Err(Refusal::new(
            table,
            tree::ERR_NOT_CREATABLE,
            "object is not creatable",
        ))
    }

    fn delete(&self, _: &str) -> Result<Vec<String>, Refusal> {
        Ok(Vec::new())
    }
}

struct Trunk {
    endpoint: &'static str,
    root: &'static str,
    uri: &'static str,
    tree: Arc<Mutex<Tree>>,
}

impl Backend for Trunk {
    fn endpoint(&self) -> &'static str {
        self.endpoint
    }
    fn root(&self) -> &'static str {
        self.root
    }
    fn uri(&self) -> &'static str {
        self.uri
    }

    fn values(&self) -> Vec<(String, String)> {
        self.tree.lock().unwrap().values()
    }

    fn schema_params(&self) -> Vec<String> {
        let t = self.tree.lock().unwrap();
        let mut out = Vec::new();
        for o in t.schema() {
            out.extend(o.params.iter().map(|p| format!("{}{}", o.path, p.name)));
            out.extend(
                t.counters(o)
                    .into_iter()
                    .map(|(c, _)| format!("{}{c}", o.path)),
            );
        }
        out
    }

    fn describe(&self) -> Vec<Described> {
        let t = self.tree.lock().unwrap();
        t.schema()
            .iter()
            .map(|o| {
                let multi = o.path.ends_with("{i}.");
                let mut params: Vec<(String, u64, u8)> = o
                    .params
                    .iter()
                    .map(|p| {
                        let access = match p.access {
                            tree::Access::ReadOnly => PARAM_READ_ONLY,
                            tree::Access::ReadWrite => PARAM_READ_WRITE,
                            tree::Access::WriteOnly => PARAM_WRITE_ONLY,
                        };
                        (p.name.to_string(), access, p.ty)
                    })
                    .collect();
                params.extend(
                    t.counters(o)
                        .into_iter()
                        .map(|(c, _)| (c, PARAM_READ_ONLY, crate::UNSIGNED_INT)),
                );
                Described {
                    path: o.path.to_string(),
                    access: if multi && o.creatable {
                        OBJ_ADD_DELETE
                    } else {
                        OBJ_READ_ONLY
                    },
                    multi,
                    params,
                    events: o.events,
                    keys: o.keys,
                }
            })
            .collect()
    }

    fn instances(&self) -> Vec<(String, Vec<(&'static str, String)>)> {
        self.tree.lock().unwrap().instances()
    }

    fn set(
        &self,
        updates: &[(String, Vec<(String, String)>)],
    ) -> Result<Vec<Vec<String>>, Refusal> {
        self.tree.lock().unwrap().controller_set(updates)
    }

    fn add(&self, table: &str, settings: &[(String, String)]) -> Result<Added, Refusal> {
        self.tree.lock().unwrap().controller_add(table, settings)
    }

    fn delete(&self, path: &str) -> Result<Vec<String>, Refusal> {
        self.tree.lock().unwrap().controller_delete(path)
    }
}

/// A Controller's subscription, as the Broker added it to this Service's
/// `Device.LocalAgent.Subscription.{i}.`.
struct Sub {
    instance: usize,
    params: Vec<(String, String)>,
}

impl Sub {
    fn get(&self, k: &str) -> &str {
        self.params
            .iter()
            .find(|(n, _)| n == k)
            .map(|(_, v)| v.as_str())
            .unwrap_or("")
    }

    fn wants(&self, notif_type: &str, path: &str) -> bool {
        self.get("NotifType") == notif_type
            && self.get("Enable") != "false"
            && self.get("Enable") != "0"
            && self
                .get("ReferenceList")
                .split(',')
                .any(|r| matches(r.trim(), path))
    }
}

struct Link {
    stream: UnixStream,
    broker: String,
}

pub struct Service<B> {
    backend: B,
    link: Mutex<Option<Link>>,
    subs: Mutex<Vec<Sub>>,
    // 32 bits: 32-bit MIPS has no 64-bit atomics. It only numbers messages.
    next_id: AtomicU32,
}

/// Starts a Service for one object of the app's [`Model`], on its own
/// thread. It connects when the Broker's socket exists and reconnects when
/// the Broker restarts.
pub fn start<M: Model>(
    schema: &'static Schema,
    model: Arc<Mutex<M>>,
    socket: Option<String>,
) -> Arc<Service<impl Backend>> {
    spawn(Flat { schema, model }, socket)
}

/// Starts a Service for a [`Tree`], registering `root`, which must be one
/// of the tree's objects.
pub fn start_tree(
    endpoint: &'static str,
    root: &'static str,
    data_model_uri: &'static str,
    tree: Arc<Mutex<Tree>>,
    socket: Option<String>,
) -> Arc<Service<impl Backend>> {
    spawn(
        Trunk {
            endpoint,
            root,
            uri: data_model_uri,
            tree,
        },
        socket,
    )
}

fn spawn<B: Backend>(backend: B, socket: Option<String>) -> Arc<Service<B>> {
    let s = Arc::new(Service {
        backend,
        link: Mutex::new(None),
        subs: Mutex::new(Vec::new()),
        next_id: AtomicU32::new(1),
    });
    let t = s.clone();
    thread::Builder::new()
        .name("usp".into())
        .stack_size(256 * 1024)
        .spawn(move || t.run(socket.as_deref()))
        .expect("usp thread");
    s
}

/// Whether `path` is taken by a requested path, where a trailing `.`
/// takes the whole subtree and `*` any one instance number.
fn matches(requested: &str, path: &str) -> bool {
    let (req, whole) = match requested.strip_suffix('.') {
        Some(r) => (r, true),
        None => (requested, false),
    };
    let mut want = req.split('.');
    let mut have = path.trim_end_matches('.').split('.');
    loop {
        match (want.next(), have.next()) {
            (None, None) => return true,
            (None, Some(_)) => return whole,
            (Some(_), None) => return false,
            (Some(w), Some(h)) => {
                let any = w == "*" && h.bytes().all(|b| b.is_ascii_digit());
                if w != h && !any {
                    return false;
                }
            }
        }
    }
}

fn error_msg(id: &str, code: u32, msg: &str, param: Option<&str>) -> Vec<u8> {
    message(id, ERROR, |b| {
        b.msg(3, |e| {
            e.fixed32(1, code).str(2, msg);
            if let Some(p) = param {
                e.msg(3, |pe| {
                    pe.str(1, p).fixed32(2, code).str(3, msg);
                });
            }
        });
    })
}

fn refused(id: &str, r: &Refusal) -> Vec<u8> {
    error_msg(id, r.code, &r.message, Some(&r.path))
}

fn bad() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "malformed USP message")
}

/// The name and value of each ParamSetting or CreateParamSetting.
fn settings(of: &[(u32, Value<'_>)]) -> Vec<(String, String)> {
    pb::all(of, 2)
        .map(|s| {
            let s = pb::fields(s.bytes()).unwrap_or_default();
            (
                pb::get(&s, 1).map(Value::str).unwrap_or("").to_string(),
                pb::get(&s, 2).map(Value::str).unwrap_or("").to_string(),
            )
        })
        .collect()
}

/// The table a row belongs to: `Device.X.T.` for `Device.X.T.3.`.
fn table_of(row: &str) -> &str {
    let t = row.trim_end_matches('.');
    t.rsplit_once('.')
        .map(|(table, _)| table)
        .map_or(row, |table| &row[..table.len() + 1])
}

impl<B: Backend> Service<B> {
    fn run(&self, fixed: Option<&str>) {
        let name = self.backend.endpoint();
        let mut said = false;
        loop {
            let socket = fixed.unwrap_or_else(|| {
                BROKER_SOCKETS
                    .into_iter()
                    .find(|p| std::path::Path::new(p).exists())
                    .unwrap_or(BROKER_SOCKETS[0])
            });
            match self.session(socket) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::NotFound && said => {}
                Err(e) => {
                    eprintln!("{name}: {socket}: {e}");
                    said = e.kind() == io::ErrorKind::NotFound;
                }
            }
            *self.link.lock().unwrap() = None;
            self.subs.lock().unwrap().clear();
            thread::sleep(Duration::from_secs(10));
        }
    }

    fn id(&self) -> String {
        format!("svc-{}", self.next_id.fetch_add(1, Ordering::Relaxed))
    }

    fn send(&self, msg: &[u8]) -> io::Result<()> {
        let mut l = self.link.lock().unwrap();
        let l = l
            .as_mut()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotConnected, "no broker"))?;
        let rec = record(self.backend.endpoint(), &l.broker, msg);
        uds::send(&mut l.stream, &[(uds::RECORD, &rec)])
    }

    fn session(&self, socket: &str) -> io::Result<()> {
        let endpoint = self.backend.endpoint();
        let mut s = UnixStream::connect(socket)?;
        uds::send(&mut s, &[(uds::HANDSHAKE, endpoint.as_bytes())])?;
        let broker = loop {
            let frame = uds::recv(&mut s)?;
            if let Some((_, v)) = frame.iter().find(|(t, _)| *t == uds::HANDSHAKE) {
                break String::from_utf8_lossy(v).into_owned();
            }
            if let Some((_, v)) = frame.iter().find(|(t, _)| *t == uds::ERROR) {
                return Err(io::Error::other(String::from_utf8_lossy(v).into_owned()));
            }
        };
        *self.link.lock().unwrap() = Some(Link {
            stream: s.try_clone()?,
            broker: broker.clone(),
        });
        let root = self.backend.root();
        let reg = message(&self.id(), REGISTER, |b| {
            b.msg(1, |r| {
                r.msg(10, |reg| {
                    reg.msg(2, |p| {
                        p.str(1, root);
                    });
                });
            });
        });
        self.send(&reg)?;
        eprintln!("{endpoint}: connected to {broker}, registering {root}");
        loop {
            for (t, v) in uds::recv(&mut s)? {
                match t {
                    uds::RECORD => self.on_record(&v)?,
                    uds::ERROR => {
                        return Err(io::Error::other(String::from_utf8_lossy(&v).into_owned()))
                    }
                    _ => {}
                }
            }
        }
    }

    fn on_record(&self, rec: &[u8]) -> io::Result<()> {
        let r = pb::fields(rec).map_err(|_| bad())?;
        let Some(nsc) = pb::get(&r, 7) else {
            // Connect and session records carry nothing this Service needs.
            return Ok(());
        };
        let nsc = pb::fields(nsc.bytes()).map_err(|_| bad())?;
        let payload = pb::get(&nsc, 2).map(Value::bytes).unwrap_or(&[]);
        let msg = pb::fields(payload).map_err(|_| bad())?;
        let header =
            pb::fields(pb::get(&msg, 1).map(Value::bytes).unwrap_or(&[])).map_err(|_| bad())?;
        let id = pb::get(&header, 1)
            .map(Value::str)
            .unwrap_or("")
            .to_string();
        let ty = pb::get(&header, 2).map(Value::uint).unwrap_or(0);
        let body =
            pb::fields(pb::get(&msg, 2).map(Value::bytes).unwrap_or(&[])).map_err(|_| bad())?;
        if ty == REGISTER_RESP || ty == ERROR {
            self.on_answer(ty, &body);
            return Ok(());
        }
        let Some(req) = pb::get(&body, 1) else {
            return Ok(()); // a response to a Notify; nothing else is expected
        };
        let req = pb::fields(req.bytes()).map_err(|_| bad())?;
        let mut created = Vec::new();
        let mut deleted = Vec::new();
        let reply = match ty {
            GET => pb::get(&req, 1).map(|g| self.get(&id, g.bytes())),
            GET_SUPPORTED_DM => pb::get(&req, 2).map(|g| self.supported(&id, g.bytes())),
            GET_INSTANCES => pb::get(&req, 3).map(|g| self.instances(&id, g.bytes())),
            SET => pb::get(&req, 4).map(|g| self.set(&id, g.bytes())),
            ADD => pb::get(&req, 5).map(|g| self.add(&id, g.bytes(), &mut created)),
            DELETE => pb::get(&req, 6).map(|g| self.delete(&id, g.bytes(), &mut deleted)),
            _ => None,
        }
        .unwrap_or_else(|| error_msg(&id, ERR_NOT_SUPPORTED, "message not supported", None));
        self.send(&reply)?;
        // The Controller learns of the change from the response first.
        for (path, keys) in created {
            self.notify_created(&path, &keys);
        }
        for path in deleted {
            self.deleted(&path);
        }
        Ok(())
    }

    fn on_answer(&self, ty: u64, body: &[(u32, Value<'_>)]) {
        let (name, root) = (self.backend.endpoint(), self.backend.root());
        if ty == ERROR {
            let e = pb::get(body, 3)
                .and_then(|e| pb::fields(e.bytes()).ok())
                .unwrap_or_default();
            eprintln!(
                "{name}: broker error {}: {}",
                pb::get(&e, 1).map(Value::uint).unwrap_or(0),
                pb::get(&e, 2).map(Value::str).unwrap_or("")
            );
        } else if registered(body).unwrap_or(false) {
            eprintln!("{name}: registered {root}");
        } else {
            eprintln!("{name}: registration of {root} refused");
        }
    }

    /// Full paths and values of everything a Get can return: the app's
    /// objects, and the subscriptions the Broker placed.
    fn all_values(&self) -> Vec<(String, String)> {
        let mut out = self.backend.values();
        for s in self.subs.lock().unwrap().iter() {
            for (k, v) in &s.params {
                out.push((format!("{SUBS}{}.{k}", s.instance), v.clone()));
            }
        }
        out
    }

    /// Whether a requested path names one of the app's objects or
    /// parameters, a part of a path above them, or the subscription table.
    fn known(&self, requested: &str) -> bool {
        if requested.starts_with(SUBS) {
            return true;
        }
        let want = tree::schema_path(requested);
        let params = self.backend.schema_params();
        if want.ends_with('.') {
            self.backend.root().starts_with(&want) || params.iter().any(|p| p.starts_with(&want))
        } else {
            params.contains(&want)
        }
    }

    fn get(&self, id: &str, g: &[u8]) -> Vec<u8> {
        let f = pb::fields(g).unwrap_or_default();
        let paths: Vec<String> = pb::all(&f, 1).map(|v| v.str().to_string()).collect();
        let values = self.all_values();
        message(id, GET_RESP, |b| {
            b.msg(2, |r| {
                r.msg(1, |gr| {
                    for p in &paths {
                        gr.msg(1, |rpr| {
                            rpr.str(1, p);
                            if !self.known(p) {
                                rpr.fixed32(2, ERR_INVALID_PATH).str(3, "invalid path");
                                return;
                            }
                            let found: Vec<(&str, &str, &str)> = values
                                .iter()
                                .filter(|(k, _)| matches(p, k))
                                .map(|(k, v)| {
                                    let (o, n) = k.rsplit_once('.').unwrap();
                                    (o, n, v.as_str())
                                })
                                .collect();
                            let mut i = 0;
                            while i < found.len() {
                                let obj = found[i].0;
                                let n = found[i..].iter().take_while(|x| x.0 == obj).count();
                                rpr.msg(4, |res| {
                                    res.str(1, &format!("{obj}."));
                                    for (_, k, v) in &found[i..i + n] {
                                        res.entry(2, k, v);
                                    }
                                });
                                i += n;
                            }
                        });
                    }
                });
            });
        })
    }

    fn supported(&self, id: &str, g: &[u8]) -> Vec<u8> {
        let f = pb::fields(g).unwrap_or_default();
        let paths: Vec<String> = pb::all(&f, 1).map(|v| v.str().to_string()).collect();
        let root = self.backend.root();
        let objects = self.backend.describe();
        message(id, GET_SUPPORTED_DM_RESP, |b| {
            b.msg(2, |r| {
                r.msg(2, |resp| {
                    for p in &paths {
                        resp.msg(1, |ror| {
                            ror.str(1, p);
                            let want = tree::schema_path(p);
                            if !(root.starts_with(&want) || want.starts_with(root)) {
                                ror.fixed32(2, ERR_INVALID_PATH).str(3, "invalid path");
                                return;
                            }
                            ror.str(4, self.backend.uri());
                            for o in objects
                                .iter()
                                .filter(|o| o.path.starts_with(&want) || want.starts_with(&o.path))
                            {
                                // Above the registered path is not ours to describe.
                                if !o.path.starts_with(root) {
                                    continue;
                                }
                                ror.msg(5, |so| {
                                    so.str(1, &o.path).uint(2, o.access).bool(3, o.multi);
                                    for (name, args) in o.events {
                                        so.msg(5, |se| {
                                            se.str(1, name);
                                            for a in *args {
                                                se.str_item(2, a);
                                            }
                                        });
                                    }
                                    for (name, access, ty) in &o.params {
                                        so.msg(6, |sp| {
                                            // Value changes are not notified.
                                            sp.str(1, name)
                                                .uint(2, *access)
                                                .uint(3, u64::from(*ty))
                                                .uint(4, 2);
                                        });
                                    }
                                    for key in o.keys {
                                        so.msg(8, |uk| {
                                            uk.str_item(1, key);
                                        });
                                    }
                                });
                            }
                        });
                    }
                });
            });
        })
    }

    /// The rows of the tables, and the subscriptions, under each requested
    /// path, each with its keys.
    fn instances(&self, id: &str, g: &[u8]) -> Vec<u8> {
        let f = pb::fields(g).unwrap_or_default();
        let paths: Vec<String> = pb::all(&f, 1).map(|v| v.str().to_string()).collect();
        let mut rows = self.backend.instances();
        for s in self.subs.lock().unwrap().iter() {
            rows.push((
                format!("{SUBS}{}.", s.instance),
                vec![("ID", s.get("ID").to_string())],
            ));
        }
        message(id, GET_INSTANCES_RESP, |b| {
            b.msg(2, |r| {
                r.msg(3, |resp| {
                    for p in &paths {
                        resp.msg(1, |rpr| {
                            rpr.str(1, p);
                            if !self.known(p) {
                                rpr.fixed32(2, ERR_INVALID_PATH).str(3, "invalid path");
                                return;
                            }
                            for (path, keys) in rows.iter().filter(|(path, _)| matches(p, path)) {
                                rpr.msg(4, |ci| {
                                    ci.str(1, path);
                                    for (k, v) in keys {
                                        ci.entry(2, k, v);
                                    }
                                });
                            }
                        });
                    }
                });
            });
        })
    }

    fn set(&self, id: &str, g: &[u8]) -> Vec<u8> {
        let f = pb::fields(g).unwrap_or_default();
        let updates: Vec<(String, Vec<(String, String)>)> = pb::all(&f, 2)
            .map(|uo| {
                let uo = pb::fields(uo.bytes()).unwrap_or_default();
                let obj = pb::get(&uo, 1).map(Value::str).unwrap_or("").to_string();
                (obj, settings(&uo))
            })
            .collect();
        let changed = match self.backend.set(&updates) {
            Ok(c) => c,
            Err(r) => return refused(id, &r),
        };
        message(id, SET_RESP, |b| {
            b.msg(2, |r| {
                r.msg(4, |sr| {
                    for ((requested, settings), objects) in updates.iter().zip(&changed) {
                        sr.msg(1, |uor| {
                            uor.str(1, requested).msg(2, |st| {
                                st.msg(2, |ok| {
                                    for o in objects {
                                        ok.msg(1, |uir| {
                                            uir.str(1, o);
                                            for (k, v) in settings {
                                                uir.entry(3, k, v);
                                            }
                                        });
                                    }
                                });
                            });
                        });
                    }
                });
            });
        })
    }

    /// Adds the Broker's rows for the Controller subscriptions that reach
    /// these objects, and Controllers' rows in the app's tables.
    fn add(
        &self,
        id: &str,
        g: &[u8],
        created: &mut Vec<(String, Vec<(&'static str, String)>)>,
    ) -> Vec<u8> {
        let f = pb::fields(g).unwrap_or_default();
        let mut out: Vec<(String, Result<Added, Refusal>)> = Vec::new();
        for co in pb::all(&f, 2) {
            let co = pb::fields(co.bytes()).unwrap_or_default();
            let path = pb::get(&co, 1).map(Value::str).unwrap_or("").to_string();
            let params = settings(&co);
            let res = if path == SUBS {
                let mut subs = self.subs.lock().unwrap();
                let instance = subs.iter().map(|s| s.instance).max().unwrap_or(0) + 1;
                let sub = Sub { instance, params };
                let sub_id = sub.get("ID").to_string();
                subs.push(sub);
                Ok((format!("{SUBS}{instance}."), vec![("ID", sub_id)]))
            } else {
                let res = self.backend.add(&path, &params);
                if let Ok(r) = &res {
                    created.push(r.clone());
                }
                res
            };
            out.push((path, res));
        }
        message(id, ADD_RESP, |b| {
            b.msg(2, |r| {
                r.msg(5, |ar| {
                    for (path, res) in &out {
                        ar.msg(1, |cor| {
                            cor.str(1, path).msg(2, |st| match res {
                                Ok((row, keys)) => {
                                    st.msg(2, |ok| {
                                        ok.str(1, row);
                                        for (k, v) in keys {
                                            ok.entry(3, k, v);
                                        }
                                    });
                                }
                                Err(r) => {
                                    st.msg(1, |e| {
                                        e.fixed32(1, r.code).str(2, &r.message);
                                    });
                                }
                            });
                        });
                    }
                });
            });
        })
    }

    fn delete(&self, id: &str, g: &[u8], deleted: &mut Vec<String>) -> Vec<u8> {
        let f = pb::fields(g).unwrap_or_default();
        let paths: Vec<String> = pb::all(&f, 2).map(|v| v.str().to_string()).collect();
        let mut out = Vec::new();
        for p in &paths {
            if p.starts_with(SUBS) {
                let mut subs = self.subs.lock().unwrap();
                let gone: Vec<String> = subs
                    .iter()
                    .map(|s| format!("{SUBS}{}.", s.instance))
                    .filter(|k| p.len() > SUBS.len() && matches(p, k))
                    .collect();
                subs.retain(|s| !gone.contains(&format!("{SUBS}{}.", s.instance)));
                out.push((p.clone(), Ok(gone)));
            } else {
                let res = self.backend.delete(p);
                if let Ok(rows) = &res {
                    deleted.extend(rows.iter().cloned());
                }
                out.push((p.clone(), res));
            }
        }
        message(id, DELETE_RESP, |b| {
            b.msg(2, |r| {
                r.msg(6, |dr| {
                    for (p, res) in &out {
                        dr.msg(1, |dor| {
                            dor.str(1, p).msg(2, |st| match res {
                                Ok(affected) => {
                                    st.msg(2, |ok| {
                                        for a in affected {
                                            ok.str_item(1, a);
                                        }
                                    });
                                }
                                Err(r) => {
                                    st.msg(1, |e| {
                                        e.fixed32(1, r.code).str(2, &r.message);
                                    });
                                }
                            });
                        });
                    }
                });
            });
        })
    }

    /// Sends one notification to every subscription that asks for it.
    fn notify(&self, notif_type: &str, path: &str, body: impl Fn(&mut Writer)) {
        let wanted: Vec<String> = self
            .subs
            .lock()
            .unwrap()
            .iter()
            .filter(|s| s.wants(notif_type, path))
            .map(|s| s.get("ID").to_string())
            .collect();
        for sub_id in wanted {
            let msg = message(&self.id(), NOTIFY, |b| {
                b.msg(1, |r| {
                    r.msg(8, |n| {
                        n.str(1, &sub_id);
                        body(n);
                    });
                });
            });
            if let Err(e) = self.send(&msg) {
                eprintln!("{}: notify: {e}", self.backend.endpoint());
            }
        }
    }

    /// Sends an event of the registered object. `name` is one of its
    /// events, with its `!`.
    pub fn event(&self, name: &str, args: &[(&str, String)]) {
        self.event_at(self.backend.root(), name, args);
    }

    /// Sends an event of any of the app's objects, by its path with
    /// instance numbers.
    pub fn event_at(&self, object: &str, name: &str, args: &[(&str, String)]) {
        let path = format!("{object}{name}");
        self.notify("Event", &path, |n| {
            n.msg(3, |e| {
                e.str(1, object).str(2, name);
                for (k, v) in args {
                    e.entry(3, k, v);
                }
            });
        });
    }

    fn notify_created(&self, row: &str, keys: &[(&'static str, String)]) {
        self.notify("ObjectCreation", table_of(row), |n| {
            n.msg(5, |c| {
                c.str(1, row);
                for (k, v) in keys {
                    c.entry(2, k, v);
                }
            });
        });
    }

    /// Tells subscribed Controllers of a row the app added to a table.
    pub fn created(&self, row: &str) {
        let keys = self
            .backend
            .instances()
            .into_iter()
            .find(|(p, _)| p == row)
            .map(|(_, k)| k)
            .unwrap_or_default();
        self.notify_created(row, &keys);
    }

    /// Tells subscribed Controllers of a row deleted from a table.
    pub fn deleted(&self, row: &str) {
        self.notify("ObjectDeletion", table_of(row), |n| {
            n.msg(6, |d| {
                d.str(1, row);
            });
        });
    }
}

/// Whether a RegisterResp body accepted every path.
fn registered(body: &[(u32, Value<'_>)]) -> Option<bool> {
    let resp = pb::fields(pb::get(body, 2)?.bytes()).ok()?;
    let rr = pb::fields(pb::get(&resp, 10)?.bytes()).ok()?;
    let mut all = true;
    for res in pb::all(&rr, 1) {
        let res = pb::fields(res.bytes()).ok()?;
        let st = pb::fields(pb::get(&res, 2)?.bytes()).ok()?;
        all &= pb::get(&st, 2).is_some();
    }
    Some(all)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tree::{obj, p, Access, Obj};

    #[test]
    fn requested_paths_match_objects_parameters_and_wildcards() {
        assert!(matches("Device.X_A_B.", "Device.X_A_B.CPUUsage"));
        assert!(matches("Device.X_A_B.CPUUsage", "Device.X_A_B.CPUUsage"));
        assert!(!matches("Device.X_A_B.CPU", "Device.X_A_B.CPUUsage"));
        assert!(matches(
            "Device.LocalAgent.Subscription.*.",
            "Device.LocalAgent.Subscription.3."
        ));
        assert!(!matches(
            "Device.LocalAgent.Subscription.*.",
            "Device.LocalAgent.Controller.3."
        ));
    }

    struct Devices;

    impl Model for Devices {
        fn values(&self) -> Vec<(&'static str, String)> {
            vec![("Interval", "60".into())]
        }
        fn set(&mut self, _: &[(String, String)]) -> Result<(), (String, String)> {
            Ok(())
        }
        fn rows(&self, table: &str) -> Vec<(u32, Vec<(&'static str, String)>)> {
            assert_eq!(table, "Device");
            vec![
                (1, vec![("PhysAddress", "02:00:00:00:00:10".into())]),
                (4, vec![("PhysAddress", "02:00:00:00:00:11".into())]),
            ]
        }
    }

    static SCHEMA: Schema = Schema {
        endpoint: "os::test",
        root: "Device.X_A_B.",
        data_model_uri: "urn:test",
        params: &[Param {
            name: "Interval",
            ty: crate::UNSIGNED_INT,
            writable: true,
        }],
        events: &[],
        tables: &[Table {
            name: "Device",
            key: "PhysAddress",
            params: &[Param {
                name: "PhysAddress",
                ty: crate::STRING,
                writable: false,
            }],
        }],
    };

    fn service<B: Backend>(backend: B) -> Service<B> {
        Service {
            backend,
            link: Mutex::new(None),
            subs: Mutex::new(Vec::new()),
            next_id: AtomicU32::new(1),
        }
    }

    fn flat() -> Service<Flat<Devices>> {
        service(Flat {
            schema: &SCHEMA,
            model: Arc::new(Mutex::new(Devices)),
        })
    }

    #[test]
    fn a_table_is_served_with_its_count_and_its_own_instance_numbers() {
        let values = flat().all_values();
        assert!(values.contains(&("Device.X_A_B.DeviceNumberOfEntries".into(), "2".into())));
        assert!(values.contains(&(
            "Device.X_A_B.Device.4.PhysAddress".into(),
            "02:00:00:00:00:11".into()
        )));
        assert!(!values
            .iter()
            .any(|(k, _)| k.starts_with("Device.X_A_B.Device.2.")));
    }

    #[test]
    fn paths_into_the_tables_are_known_and_others_are_not() {
        let s = flat();
        for known in [
            "Device.X_A_B.",
            "Device.",
            "Device.X_A_B.Device.",
            "Device.X_A_B.Device.*.",
            "Device.X_A_B.Device.4.PhysAddress",
            "Device.X_A_B.DeviceNumberOfEntries",
            "Device.X_A_B.Interval",
            "Device.LocalAgent.Subscription.1.",
        ] {
            assert!(s.known(known), "{known}");
        }
        for unknown in [
            "Device.X_A_B.Device.4.Name",
            "Device.X_A_B.Other.",
            "Device.X_A_B.Devices",
        ] {
            assert!(!s.known(unknown), "{unknown}");
        }
    }

    #[test]
    fn a_subscription_wants_its_notifications_only() {
        let sub = |enable: &str, ty: &str, refs: &str| Sub {
            instance: 1,
            params: vec![
                ("Enable".into(), enable.into()),
                ("NotifType".into(), ty.into()),
                ("ReferenceList".into(), refs.into()),
            ],
        };
        let ev = |e| sub(e, "Event", "Device.X_A_B.Sample!");
        assert!(ev("true").wants("Event", "Device.X_A_B.Sample!"));
        assert!(!ev("true").wants("ValueChange", "Device.X_A_B.Sample!"));
        assert!(!ev("true").wants("Event", "Device.X_A_B.Other!"));
        assert!(!ev("false").wants("Event", "Device.X_A_B.Sample!"));
        let oc = sub("true", "ObjectCreation", "Device.LMAP.Report.");
        assert!(oc.wants("ObjectCreation", table_of("Device.LMAP.Report.7.")));
        assert!(!oc.wants("ObjectCreation", table_of("Device.LMAP.Event.7.")));
    }

    #[test]
    fn rows_belong_to_their_table() {
        assert_eq!(table_of("Device.LMAP.Report.7."), "Device.LMAP.Report.");
        assert_eq!(
            table_of("Device.LMAP.Report.7.Result.2."),
            "Device.LMAP.Report.7.Result."
        );
    }

    static TREE: &[Obj] = &[
        obj(
            "Device.T.",
            false,
            &[p("Version", crate::STRING, Access::ReadOnly)],
        ),
        Obj {
            keys: &["Alias"],
            ..obj(
                "Device.T.Row.{i}.",
                true,
                &[
                    p("Alias", crate::STRING, Access::ReadWrite),
                    p("Key", crate::STRING, Access::WriteOnly),
                ],
            )
        },
        obj(
            "Device.T.Log.{i}.",
            false,
            &[p("Text", crate::STRING, Access::ReadOnly)],
        ),
    ];

    fn trunk() -> Service<Trunk> {
        service(Trunk {
            endpoint: "os::t",
            root: "Device.T.",
            uri: "urn:t",
            tree: Arc::new(Mutex::new(Tree::new(TREE))),
        })
    }

    #[test]
    fn a_tree_describes_its_tables_and_who_may_create_rows() {
        let d = trunk().backend.describe();
        let row = d.iter().find(|o| o.path == "Device.T.Row.{i}.").unwrap();
        assert_eq!((row.access, row.multi), (OBJ_ADD_DELETE, true));
        assert!(row
            .params
            .contains(&("Key".into(), PARAM_WRITE_ONLY, crate::STRING)));
        let log = d.iter().find(|o| o.path == "Device.T.Log.{i}.").unwrap();
        assert_eq!(log.access, OBJ_READ_ONLY);
        let top = d.iter().find(|o| o.path == "Device.T.").unwrap();
        assert!(top.params.contains(&(
            "RowNumberOfEntries".into(),
            PARAM_READ_ONLY,
            crate::UNSIGNED_INT
        )));
    }

    #[test]
    fn a_tree_is_added_to_set_and_deleted_through_the_service() {
        let s = trunk();
        let (row, keys) = s.backend.add("Device.T.Row.", &[]).unwrap();
        assert_eq!(row, "Device.T.Row.1.");
        assert_eq!(keys, [("Alias", "cpe-1".to_string())]);
        assert!(s.known("Device.T.Row.1.Alias"));
        assert!(s.known("Device.T.RowNumberOfEntries"));
        assert!(!s.known("Device.T.Row.1.Nope"));
        let changed = s
            .backend
            .set(&[("Device.T.Row.*.".into(), vec![("Alias".into(), "a".into())])])
            .unwrap();
        assert_eq!(changed, [["Device.T.Row.1."]]);
        assert_eq!(
            s.backend.add("Device.T.Log.", &[]).unwrap_err().code,
            tree::ERR_NOT_CREATABLE
        );
        assert_eq!(
            s.backend.delete("Device.T.Row.1.").unwrap(),
            ["Device.T.Row.1."]
        );
    }
}
