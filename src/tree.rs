//! A data model held in memory: objects, tables Controllers can add rows
//! to and delete them from, and their parameters, served by a Service
//! as they are (see [`crate::service::start_tree`]).
//!
//! The schema names every object by its path with each instance number
//! written `{i}`, as the Broadband Forum's data models do. The tree
//! checks what a Controller sends against it: the parameter exists and
//! is writable, the value fits its type and enumeration, a table's
//! unique keys stay unique. The app adds its own checks across
//! parameters with [`Tree::rules`]. A Controller's change is applied to a
//! copy and kept only when every check passes, so it lands whole or not
//! at all.
//!
//! The app reads the tree, and writes to it, through the same paths. It
//! may write what a Controller may not: read-only parameters and rows of
//! read-only tables. Every change a Controller makes bumps
//! [`Tree::generation`], which is how the app learns of it.

use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Access {
    ReadOnly,
    ReadWrite,
    /// Writable but never read back, such as a credential.
    WriteOnly,
}

/// A parameter of an object.
pub struct P {
    pub name: &'static str,
    /// USP ParamValueType, such as [`crate::STRING`].
    pub ty: u8,
    pub access: Access,
    pub default: &'static str,
    /// The values an enumeration allows; empty for any.
    pub values: &'static [&'static str],
}

/// A shorthand for a parameter with no default and no enumeration.
pub const fn p(name: &'static str, ty: u8, access: Access) -> P {
    P {
        name,
        ty,
        access,
        default: "",
        values: &[],
    }
}

/// An object: a single object, or a table when its path ends in `{i}.`.
pub struct Obj {
    pub path: &'static str,
    /// Whether a Controller may add rows to the table and delete them.
    pub creatable: bool,
    pub params: &'static [P],
    /// Parameters whose values are unique across the rows of a table.
    /// Each is a key on its own; an empty value is not compared.
    pub keys: &'static [&'static str],
    /// The name of the parameter on the parent that counts the rows, when
    /// it is not `<table>NumberOfEntries`.
    pub counter: &'static str,
    /// Event names, with their `!`, and their arguments.
    pub events: &'static [(&'static str, &'static [&'static str])],
}

/// An object with nothing but its path and parameters.
pub const fn obj(path: &'static str, creatable: bool, params: &'static [P]) -> Obj {
    Obj {
        path,
        creatable,
        params,
        keys: &[],
        counter: "",
        events: &[],
    }
}

/// Why a change was refused: the path it concerns, a USP error code and
/// a message.
#[derive(Debug, Clone, PartialEq)]
pub struct Refusal {
    pub path: String,
    pub code: u32,
    pub message: String,
}

impl Refusal {
    pub fn new(path: impl Into<String>, code: u32, message: impl Into<String>) -> Refusal {
        Refusal {
            path: path.into(),
            code,
            message: message.into(),
        }
    }
}

// USP error codes (TR-369, Error Codes).
pub const ERR_INVALID_TYPE: u32 = 7011;
pub const ERR_INVALID_VALUE: u32 = 7012;
pub const ERR_NOT_WRITABLE: u32 = 7013;
pub const ERR_VALUE_CONFLICT: u32 = 7014;
pub const ERR_NO_OBJECT: u32 = 7016;
pub const ERR_NOT_TABLE: u32 = 7018;
pub const ERR_NOT_CREATABLE: u32 = 7019;
pub const ERR_UNSUPPORTED_PARAM: u32 = 7010;
pub const ERR_INVALID_PATH: u32 = 7026;

/// A row a Controller added: its path, and its unique keys with their
/// values.
pub type Added = (String, Vec<(&'static str, String)>);

/// Checks across parameters, run on the whole tree after a Controller's
/// change and before it is kept.
pub type Rules = fn(&Tree) -> Result<(), Refusal>;

#[derive(Clone)]
pub struct Tree {
    schema: &'static [Obj],
    /// Every object that exists, by its path with instance numbers, and
    /// its parameter values. Counters are not stored.
    objects: BTreeMap<String, BTreeMap<&'static str, String>>,
    /// The last instance number given out in each table, so a number is
    /// never reused.
    last: BTreeMap<String, u32>,
    rules: Option<Rules>,
    generation: u64,
    /// Where what Controllers wrote is kept, so a restart or an update of
    /// the app does not lose it.
    store: Option<std::path::PathBuf>,
}

fn escape(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('\t', "\\t")
        .replace('\n', "\\n")
}

fn unescape(s: &str) -> String {
    let mut out = String::new();
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('t') => out.push('\t'),
                Some('n') => out.push('\n'),
                Some(o) => out.push(o),
                None => {}
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// The path of a schema object with every `{i}` replaced by `*`-free
/// instance numbers taken from `path`, or the table path of a row.
fn table_of(row: &str) -> Option<&str> {
    let t = row.strip_suffix('.')?;
    let (table, n) = t.rsplit_once('.')?;
    (!n.is_empty() && n.bytes().all(|b| b.is_ascii_digit())).then(|| &row[..table.len() + 1])
}

/// A path with each instance number written `{i}`.
pub fn schema_path(path: &str) -> String {
    path.split('.')
        .map(|seg| {
            if seg == "*" || (!seg.is_empty() && seg.bytes().all(|b| b.is_ascii_digit())) {
                "{i}"
            } else {
                seg
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

fn valid(p: &P, v: &str) -> Result<(), (u32, String)> {
    let ok = match p.ty {
        crate::BOOLEAN => matches!(v, "true" | "false" | "1" | "0"),
        crate::UNSIGNED_INT => v.parse::<u32>().is_ok(),
        crate::UNSIGNED_LONG => v.parse::<u64>().is_ok(),
        crate::INT => v.parse::<i32>().is_ok(),
        crate::LONG => v.parse::<i64>().is_ok(),
        crate::DATE_TIME => v.is_empty() || is_date_time(v),
        _ => true,
    };
    if !ok {
        return Err((ERR_INVALID_TYPE, format!("{} is not a valid value", p.name)));
    }
    if !p.values.is_empty() && !p.values.contains(&v) {
        return Err((
            ERR_INVALID_VALUE,
            format!("{} is one of {}", p.name, p.values.join(", ")),
        ));
    }
    Ok(())
}

/// RFC 3339 in UTC, as TR-181's dateTime: `YYYY-MM-DDTHH:MM:SS[.f]Z`.
fn is_date_time(v: &str) -> bool {
    let b = v.as_bytes();
    if b.len() < 20 || b[b.len() - 1] != b'Z' {
        return false;
    }
    let digits = |r: std::ops::Range<usize>| b[r].iter().all(u8::is_ascii_digit);
    digits(0..4)
        && b[4] == b'-'
        && digits(5..7)
        && b[7] == b'-'
        && digits(8..10)
        && b[10] == b'T'
        && digits(11..13)
        && b[13] == b':'
        && digits(14..16)
        && b[16] == b':'
        && digits(17..19)
        && (b.len() == 20 || (b[19] == b'.' && digits(20..b.len() - 1) && b.len() > 21))
}

fn normalise(p: &P, v: &str) -> String {
    match (p.ty, v) {
        (crate::BOOLEAN, "1") => "true".into(),
        (crate::BOOLEAN, "0") => "false".into(),
        _ => v.to_string(),
    }
}

impl Tree {
    /// A tree with every single object that has no table above it, each
    /// with its parameters' defaults.
    pub fn new(schema: &'static [Obj]) -> Tree {
        let mut t = Tree {
            schema,
            objects: BTreeMap::new(),
            last: BTreeMap::new(),
            rules: None,
            generation: 0,
            store: None,
        };
        for o in schema.iter().filter(|o| !o.path.contains("{i}")) {
            t.create(o.path);
        }
        t
    }

    /// Checks the app's own rules on every change a Controller makes.
    pub fn rules(mut self, rules: Rules) -> Tree {
        self.rules = Some(rules);
        self
    }

    /// Keeps what Controllers write in the file at `path`: read back now,
    /// and written again after every change a Controller makes. Only what a
    /// Controller can write is kept, writable parameters and the rows of
    /// tables it can add to; what the app sets itself is its own to set
    /// again. A file that cannot be read is left alone and started over.
    pub fn persist(mut self, path: impl Into<std::path::PathBuf>) -> Tree {
        let path = path.into();
        if let Ok(text) = std::fs::read_to_string(&path) {
            self.load(&text);
        }
        self.store = Some(path);
        self
    }

    fn load(&mut self, text: &str) {
        let mut lines: Vec<Vec<String>> = text
            .lines()
            .map(|l| l.split('\t').map(unescape).collect())
            .collect();
        // Rows before their parameters, parents before children.
        lines.sort_by(|a, b| (a[0] != "O", a.get(1)).cmp(&(b[0] != "O", b.get(1))));
        for f in &lines {
            match f.as_slice() {
                [kind, row] if kind == "O" => {
                    let creatable = self.def(&schema_path(row)).is_some_and(|d| d.creatable);
                    let parent_there = table_of(row).is_some_and(|t| {
                        let t = &t[..t.len() - 1];
                        t.rfind('.').is_some_and(|i| self.exists(&t[..i + 1]))
                    });
                    if creatable && parent_there && !self.exists(row) {
                        self.create(row);
                    }
                }
                [kind, table, n] if kind == "L" => {
                    if let Ok(n) = n.parse::<u32>() {
                        let last = self.last.entry(table.clone()).or_insert(0);
                        *last = (*last).max(n);
                    }
                }
                [kind, object, name, value] if kind == "V" => {
                    let Some(def) = self.def(&schema_path(object)) else {
                        continue;
                    };
                    if let Some(p) = def.params.iter().find(|p| p.name == *name) {
                        if p.access != Access::ReadOnly && valid(p, value).is_ok() {
                            self.set(object, p.name, value.clone());
                        }
                    }
                }
                _ => {}
            }
        }
        for row in self.objects.keys().cloned().collect::<Vec<_>>() {
            if let Some(table) = table_of(&row) {
                let n = row[table.len()..row.len() - 1].parse::<u32>().unwrap_or(0);
                let last = self.last.entry(table.to_string()).or_insert(0);
                *last = (*last).max(n);
            }
        }
    }

    fn save(&self) {
        let Some(path) = &self.store else { return };
        let mut out = String::new();
        for (object, params) in &self.objects {
            let Some(def) = self.def(&schema_path(object)) else {
                continue;
            };
            if table_of(object).is_some() {
                if !def.creatable {
                    continue;
                }
                out.push_str(&format!("O\t{}\n", escape(object)));
            }
            for p in def.params.iter().filter(|p| p.access != Access::ReadOnly) {
                if let Some(v) = params.get(p.name) {
                    out.push_str(&format!(
                        "V\t{}\t{}\t{}\n",
                        escape(object),
                        p.name,
                        escape(v)
                    ));
                }
            }
        }
        for (table, n) in &self.last {
            out.push_str(&format!("L\t{}\t{n}\n", escape(table)));
        }
        let tmp = path.with_extension("new");
        let written = std::fs::write(&tmp, out).and_then(|_| std::fs::rename(&tmp, path));
        if let Err(e) = written {
            eprintln!("usp: cannot keep settings in {}: {e}", path.display());
        }
    }

    pub fn schema(&self) -> &'static [Obj] {
        self.schema
    }

    /// Bumped by every change a Controller makes.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    fn def(&self, schema_path: &str) -> Option<&'static Obj> {
        self.schema.iter().find(|o| o.path == schema_path)
    }

    /// Creates `path` with its defaults, and the single objects directly
    /// under it.
    fn create(&mut self, path: &str) {
        let Some(def) = self.def(&schema_path(path)) else {
            return;
        };
        let values = def
            .params
            .iter()
            .map(|p| (p.name, p.default.to_string()))
            .collect();
        self.objects.insert(path.to_string(), values);
        let children: Vec<&str> = self
            .schema
            .iter()
            .filter(|o| {
                o.path
                    .strip_prefix(def.path)
                    .is_some_and(|rest| !rest.contains("{i}") && rest.matches('.').count() == 1)
            })
            .map(|o| o.path)
            .collect();
        for c in children {
            let child = format!("{path}{}", &c[def.path.len()..]);
            self.create(&child);
        }
    }

    /// The value of a parameter, by its full path.
    pub fn get(&self, path: &str) -> Option<&str> {
        let (obj, name) = path.rsplit_once('.')?;
        self.objects
            .get(&path[..obj.len() + 1])?
            .get(name)
            .map(String::as_str)
    }

    /// A parameter of an object, or "" when either does not exist.
    pub fn value(&self, object: &str, name: &str) -> &str {
        self.objects
            .get(object)
            .and_then(|o| o.get(name))
            .map(String::as_str)
            .unwrap_or("")
    }

    pub fn exists(&self, object: &str) -> bool {
        self.objects.contains_key(object)
    }

    /// The rows of a table, by the table's path with instance numbers,
    /// such as `Device.LMAP.MeasurementAgent.1.Schedule.`, in order of
    /// their instance numbers.
    pub fn rows(&self, table: &str) -> Vec<String> {
        let mut rows: Vec<(u32, String)> = self
            .objects
            .keys()
            .filter_map(|k| {
                let n = k.strip_prefix(table)?.strip_suffix('.')?;
                Some((n.parse().ok()?, k.clone()))
            })
            .collect();
        rows.sort();
        rows.into_iter().map(|(_, k)| k).collect()
    }

    /// Writes a parameter as the app, whatever its access.
    pub fn set(&mut self, object: &str, name: &'static str, value: impl Into<String>) {
        if let Some(o) = self.objects.get_mut(object) {
            if let Some(v) = o.get_mut(name) {
                *v = value.into();
            }
        }
    }

    /// Adds a row to a table as the app, whatever the table's access, and
    /// returns its path.
    pub fn add(&mut self, table: &str, values: &[(&str, &str)]) -> Option<String> {
        let def = self.def(&format!("{}{{i}}.", schema_path(table)))?;
        let parent = table.rsplit_once('.').map(|_| table)?;
        let parent_obj = &parent[..parent[..parent.len() - 1].rfind('.')? + 1];
        if !self.exists(parent_obj) {
            return None;
        }
        let n = self.last.get(table).copied().unwrap_or(0) + 1;
        self.last.insert(table.to_string(), n);
        let row = format!("{table}{n}.");
        self.create(&row);
        for (k, v) in values {
            if let Some(p) = def.params.iter().find(|p| p.name == *k) {
                self.set(&row, p.name, *v);
            }
        }
        if def.params.iter().any(|p| p.name == "Alias") && self.value(&row, "Alias").is_empty() {
            self.set(&row, "Alias", format!("cpe-{n}"));
        }
        Some(row)
    }

    /// Deletes a row and everything under it, as the app.
    pub fn delete(&mut self, row: &str) -> bool {
        let before = self.objects.len();
        self.objects.retain(|k, _| !k.starts_with(row));
        self.objects.len() != before
    }

    /// Full paths and values of every parameter, counters included, with
    /// each object's parameters together. Write-only parameters read as
    /// empty, as USP requires.
    pub fn values(&self) -> Vec<(String, String)> {
        let mut out = Vec::new();
        for (path, params) in &self.objects {
            let Some(def) = self.def(&schema_path(path)) else {
                continue;
            };
            for p in def.params {
                let v = if p.access == Access::WriteOnly {
                    String::new()
                } else {
                    params.get(p.name).cloned().unwrap_or_default()
                };
                out.push((format!("{path}{}", p.name), v));
            }
            for (name, table) in self.counters(def) {
                let n = self.rows(&format!("{path}{table}.")).len();
                out.push((format!("{path}{name}"), n.to_string()));
            }
        }
        out
    }

    /// The counter parameters of an object: each name, and the name of the
    /// table it counts.
    pub fn counters(&self, def: &Obj) -> Vec<(String, &'static str)> {
        self.schema
            .iter()
            .filter_map(|o| {
                let rest = o.path.strip_prefix(def.path)?;
                let name = rest.strip_suffix(".{i}.")?;
                (!name.contains('.')).then(|| {
                    let counter = if o.counter.is_empty() {
                        format!("{name}NumberOfEntries")
                    } else {
                        o.counter.to_string()
                    };
                    (counter, name)
                })
            })
            .collect()
    }

    /// Every row and its unique keys with their values, for GetInstances.
    pub fn instances(&self) -> Vec<(String, Vec<(&'static str, String)>)> {
        self.objects
            .iter()
            .filter(|(k, _)| table_of(k).is_some())
            .filter_map(|(k, v)| {
                let def = self.def(&schema_path(k))?;
                let keys = def
                    .keys
                    .iter()
                    .map(|key| (*key, v.get(key).cloned().unwrap_or_default()))
                    .collect();
                Some((k.clone(), keys))
            })
            .collect()
    }

    /// The objects a path names: one object, or every one a `*` matches.
    pub fn resolve(&self, path: &str) -> Vec<String> {
        if !path.contains('*') {
            return if self.exists(path) {
                vec![path.to_string()]
            } else {
                vec![]
            };
        }
        let want: Vec<&str> = path.trim_end_matches('.').split('.').collect();
        self.objects
            .keys()
            .filter(|k| {
                let have: Vec<&str> = k.trim_end_matches('.').split('.').collect();
                have.len() == want.len()
                    && want.iter().zip(&have).all(|(w, h)| {
                        w == h || (*w == "*" && h.bytes().all(|b| b.is_ascii_digit()))
                    })
            })
            .cloned()
            .collect()
    }

    fn check_unique(&self, row: &str) -> Result<(), Refusal> {
        let Some(table) = table_of(row) else {
            return Ok(());
        };
        let Some(def) = self.def(&schema_path(row)) else {
            return Ok(());
        };
        for key in def.keys {
            let v = self.value(row, key);
            if v.is_empty() {
                continue;
            }
            let clash = self
                .rows(table)
                .iter()
                .any(|other| other != row && self.value(other, key) == v);
            if clash {
                return Err(Refusal::new(
                    format!("{row}{key}"),
                    ERR_VALUE_CONFLICT,
                    format!("{key} {v} is already used in {table}"),
                ));
            }
        }
        Ok(())
    }

    fn commit(&mut self, next: Tree) -> Result<(), Refusal> {
        if let Some(rules) = self.rules {
            rules(&next)?;
        }
        *self = next;
        self.generation += 1;
        self.save();
        Ok(())
    }

    /// A Controller's Set: each object path, which may hold `*`, and the
    /// settings for it. Returns, for each, the objects it changed.
    pub fn controller_set(
        &mut self,
        updates: &[(String, Vec<(String, String)>)],
    ) -> Result<Vec<Vec<String>>, Refusal> {
        let mut next = self.clone();
        let mut done = Vec::new();
        for (path, settings) in updates {
            let objects = self.resolve(path);
            if objects.is_empty() {
                return Err(Refusal::new(path, ERR_NO_OBJECT, "object does not exist"));
            }
            for o in &objects {
                let o = o.as_str();
                let def = self
                    .def(&schema_path(o))
                    .ok_or_else(|| Refusal::new(o, ERR_INVALID_PATH, "invalid path"))?;
                for (name, value) in settings {
                    let full = format!("{o}{name}");
                    let p = def.params.iter().find(|p| p.name == name).ok_or_else(|| {
                        Refusal::new(&full, ERR_UNSUPPORTED_PARAM, "no such parameter")
                    })?;
                    if p.access == Access::ReadOnly {
                        return Err(Refusal::new(&full, ERR_NOT_WRITABLE, "not writable"));
                    }
                    valid(p, value).map_err(|(c, m)| Refusal::new(&full, c, m))?;
                    next.set(o, p.name, normalise(p, value));
                }
                next.check_unique(o)?;
            }
            done.push(objects);
        }
        self.commit(next)?;
        Ok(done)
    }

    /// A Controller's Add: the table's path with instance numbers, and the
    /// new row's settings. Returns the row's path and its unique keys.
    pub fn controller_add(
        &mut self,
        table: &str,
        settings: &[(String, String)],
    ) -> Result<Added, Refusal> {
        let def = self
            .def(&format!("{}{{i}}.", schema_path(table)))
            .ok_or_else(|| {
                if self.def(&schema_path(table)).is_some() {
                    Refusal::new(table, ERR_NOT_TABLE, "object is not a table")
                } else {
                    Refusal::new(table, ERR_INVALID_PATH, "invalid path")
                }
            })?;
        if !def.creatable {
            return Err(Refusal::new(
                table,
                ERR_NOT_CREATABLE,
                "object is not creatable",
            ));
        }
        let mut next = self.clone();
        let row = next
            .add(table, &[])
            .ok_or_else(|| Refusal::new(table, ERR_NO_OBJECT, "object does not exist"))?;
        for (name, value) in settings {
            let full = format!("{row}{name}");
            let p =
                def.params.iter().find(|p| p.name == name).ok_or_else(|| {
                    Refusal::new(&full, ERR_UNSUPPORTED_PARAM, "no such parameter")
                })?;
            if p.access == Access::ReadOnly {
                return Err(Refusal::new(&full, ERR_NOT_WRITABLE, "not writable"));
            }
            valid(p, value).map_err(|(c, m)| Refusal::new(&full, c, m))?;
            next.set(&row, p.name, normalise(p, value));
        }
        next.check_unique(&row)?;
        let keys = def
            .keys
            .iter()
            .map(|k| (*k, next.value(&row, k).to_string()))
            .collect();
        self.commit(next)?;
        Ok((row, keys))
    }

    /// A Controller's Delete: a row's path, which may hold `*`. Returns the
    /// rows deleted.
    pub fn controller_delete(&mut self, path: &str) -> Result<Vec<String>, Refusal> {
        let rows = self.resolve(path);
        let mut next = self.clone();
        for row in &rows {
            let creatable = self.def(&schema_path(row)).is_some_and(|d| d.creatable);
            if table_of(row).is_none() || !creatable {
                return Err(Refusal::new(
                    row,
                    ERR_NOT_CREATABLE,
                    "object is not deletable",
                ));
            }
            next.delete(row);
        }
        if !rows.is_empty() {
            self.commit(next)?;
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BOOLEAN, DATE_TIME, STRING, UNSIGNED_INT};

    const RW: Access = Access::ReadWrite;
    const RO: Access = Access::ReadOnly;

    static SCHEMA: &[Obj] = &[
        obj("Device.X.", false, &[p("Version", STRING, RO)]),
        Obj {
            keys: &["Alias", "Name"],
            ..obj(
                "Device.X.Agent.{i}.",
                true,
                &[
                    p("Alias", STRING, RW),
                    P {
                        default: "false",
                        ..p("Enable", BOOLEAN, RW)
                    },
                    p("Name", STRING, RW),
                    p("Secret", STRING, Access::WriteOnly),
                    P {
                        values: &["Sequential", "Parallel"],
                        default: "Sequential",
                        ..p("Mode", STRING, RW)
                    },
                    p("Last", DATE_TIME, RW),
                ],
            )
        },
        obj(
            "Device.X.Agent.{i}.Timer.",
            false,
            &[p("Interval", UNSIGNED_INT, RW)],
        ),
        Obj {
            keys: &["Alias"],
            ..obj(
                "Device.X.Agent.{i}.Option.{i}.",
                true,
                &[p("Alias", STRING, RW), p("Value", STRING, RW)],
            )
        },
        Obj {
            counter: "ResultCount",
            ..obj("Device.X.Result.{i}.", false, &[p("Status", STRING, RO)])
        },
    ];

    fn s(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn rows_are_added_with_defaults_children_and_an_alias() {
        let mut t = Tree::new(SCHEMA);
        assert!(t.exists("Device.X."));
        let (row, keys) = t
            .controller_add("Device.X.Agent.", &s(&[("Name", "a")]))
            .unwrap();
        assert_eq!(row, "Device.X.Agent.1.");
        assert_eq!(keys, [("Alias", "cpe-1".into()), ("Name", "a".into())]);
        assert_eq!(t.get("Device.X.Agent.1.Mode"), Some("Sequential"));
        assert!(t.exists("Device.X.Agent.1.Timer."));
        assert_eq!(t.generation(), 1);
        let values = t.values();
        assert!(values.contains(&("Device.X.AgentNumberOfEntries".into(), "1".into())));
        assert!(values.contains(&("Device.X.ResultCount".into(), "0".into())));
        assert!(values.contains(&("Device.X.Agent.1.OptionNumberOfEntries".into(), "0".into())));
    }

    #[test]
    fn instance_numbers_are_never_reused() {
        let mut t = Tree::new(SCHEMA);
        t.controller_add("Device.X.Agent.", &[]).unwrap();
        t.controller_add("Device.X.Agent.", &[]).unwrap();
        assert_eq!(
            t.controller_delete("Device.X.Agent.2.").unwrap(),
            ["Device.X.Agent.2."]
        );
        let (row, _) = t.controller_add("Device.X.Agent.", &[]).unwrap();
        assert_eq!(row, "Device.X.Agent.3.");
        assert_eq!(
            t.rows("Device.X.Agent."),
            ["Device.X.Agent.1.", "Device.X.Agent.3."]
        );
    }

    #[test]
    fn a_deleted_row_takes_everything_under_it() {
        let mut t = Tree::new(SCHEMA);
        t.controller_add("Device.X.Agent.", &[]).unwrap();
        t.controller_add("Device.X.Agent.1.Option.", &[]).unwrap();
        t.controller_delete("Device.X.Agent.*.").unwrap();
        assert!(!t.exists("Device.X.Agent.1.Option.1."));
        assert!(!t.exists("Device.X.Agent.1.Timer."));
    }

    #[test]
    fn values_are_checked_against_the_schema() {
        let mut t = Tree::new(SCHEMA);
        t.controller_add("Device.X.Agent.", &[]).unwrap();
        let set = |t: &mut Tree, k: &str, v: &str| {
            t.controller_set(&[("Device.X.Agent.1.".into(), s(&[(k, v)]))])
                .map_err(|r| r.code)
        };
        assert_eq!(set(&mut t, "Enable", "yes"), Err(ERR_INVALID_TYPE));
        assert_eq!(set(&mut t, "Mode", "Pipelined"), Err(ERR_INVALID_VALUE));
        assert_eq!(set(&mut t, "Nope", "1"), Err(ERR_UNSUPPORTED_PARAM));
        assert_eq!(set(&mut t, "Last", "yesterday"), Err(ERR_INVALID_TYPE));
        assert!(set(&mut t, "Last", "2026-12-14T01:00:00Z").is_ok());
        assert!(set(&mut t, "Last", "2026-12-14T01:00:00.25Z").is_ok());
        assert!(set(&mut t, "Enable", "1").is_ok());
        assert_eq!(t.get("Device.X.Agent.1.Enable"), Some("true"));
        assert_eq!(
            t.controller_set(&[("Device.X.".into(), s(&[("Version", "2")]))])
                .map_err(|r| r.code),
            Err(ERR_NOT_WRITABLE)
        );
        assert_eq!(
            t.controller_add("Device.X.Result.", &[])
                .map_err(|r| r.code),
            Err(ERR_NOT_CREATABLE)
        );
        assert_eq!(
            t.controller_add("Device.X.", &[]).map_err(|r| r.code),
            Err(ERR_NOT_TABLE)
        );
    }

    #[test]
    fn unique_keys_stay_unique() {
        let mut t = Tree::new(SCHEMA);
        t.controller_add("Device.X.Agent.", &s(&[("Name", "a")]))
            .unwrap();
        let clash = t
            .controller_add("Device.X.Agent.", &s(&[("Name", "a")]))
            .unwrap_err();
        assert_eq!(clash.code, ERR_VALUE_CONFLICT);
        assert_eq!(t.rows("Device.X.Agent.").len(), 1);
        t.controller_add("Device.X.Agent.", &s(&[("Name", "b")]))
            .unwrap();
        let err = t
            .controller_set(&[("Device.X.Agent.2.".into(), s(&[("Name", "a")]))])
            .unwrap_err();
        assert_eq!(err.path, "Device.X.Agent.2.Name");
    }

    #[test]
    fn a_set_lands_whole_or_not_at_all() {
        let mut t = Tree::new(SCHEMA);
        t.controller_add("Device.X.Agent.", &[]).unwrap();
        t.controller_add("Device.X.Agent.", &[]).unwrap();
        let err = t.controller_set(&[
            ("Device.X.Agent.*.".into(), s(&[("Enable", "true")])),
            ("Device.X.Agent.1.".into(), s(&[("Mode", "Wrong")])),
        ]);
        assert!(err.is_err());
        assert_eq!(t.get("Device.X.Agent.2.Enable"), Some("false"));
        let done = t
            .controller_set(&[("Device.X.Agent.*.".into(), s(&[("Enable", "true")]))])
            .unwrap();
        assert_eq!(done, [["Device.X.Agent.1.", "Device.X.Agent.2."]]);
        assert_eq!(t.get("Device.X.Agent.2.Enable"), Some("true"));
    }

    #[test]
    fn the_apps_rules_can_refuse_a_change() {
        fn one_enabled(t: &Tree) -> Result<(), Refusal> {
            let on = t
                .rows("Device.X.Agent.")
                .iter()
                .filter(|r| t.value(r, "Enable") == "true")
                .count();
            if on > 1 {
                return Err(Refusal::new(
                    "Device.X.Agent.",
                    ERR_INVALID_VALUE,
                    "one only",
                ));
            }
            Ok(())
        }
        let mut t = Tree::new(SCHEMA).rules(one_enabled);
        t.controller_add("Device.X.Agent.", &s(&[("Enable", "true")]))
            .unwrap();
        assert!(t
            .controller_add("Device.X.Agent.", &s(&[("Enable", "true")]))
            .is_err());
        assert_eq!(t.generation(), 1);
    }

    #[test]
    fn write_only_values_read_back_empty() {
        let mut t = Tree::new(SCHEMA);
        t.controller_add("Device.X.Agent.", &s(&[("Secret", "k")]))
            .unwrap();
        assert_eq!(t.get("Device.X.Agent.1.Secret"), Some("k"));
        assert!(t
            .values()
            .contains(&("Device.X.Agent.1.Secret".into(), String::new())));
    }

    #[test]
    fn the_app_writes_what_a_controller_cannot() {
        let mut t = Tree::new(SCHEMA);
        let row = t.add("Device.X.Result.", &[("Status", "ok")]).unwrap();
        assert_eq!(t.get(&format!("{row}Status")), Some("ok"));
        t.set("Device.X.", "Version", "1.0");
        assert_eq!(t.get("Device.X.Version"), Some("1.0"));
        assert_eq!(t.generation(), 0);
        assert_eq!(t.add("Device.X.Agent.7.Option.", &[]), None);
    }

    #[test]
    fn instances_carry_their_keys() {
        let mut t = Tree::new(SCHEMA);
        t.controller_add("Device.X.Agent.", &s(&[("Name", "a")]))
            .unwrap();
        let inst = t.instances();
        assert_eq!(
            inst,
            [(
                "Device.X.Agent.1.".to_string(),
                vec![("Alias", "cpe-1".to_string()), ("Name", "a".to_string())]
            )]
        );
    }

    #[test]
    fn what_controllers_wrote_survives_a_restart() {
        let dir = std::env::temp_dir().join(format!("usp-persist-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("tree");
        let _ = std::fs::remove_file(&file);

        let mut t = Tree::new(SCHEMA).persist(&file);
        let (a1, _) = t
            .controller_add("Device.X.Agent.", &s(&[("Name", "one\twith tab")]))
            .unwrap();
        let (a2, _) = t
            .controller_add("Device.X.Agent.", &s(&[("Name", "two")]))
            .unwrap();
        t.controller_add(&format!("{a2}Option."), &s(&[("Value", "v")]))
            .unwrap();
        t.controller_set(&[(format!("{a2}Timer."), s(&[("Interval", "30")]))])
            .unwrap();
        t.controller_delete(&a1).unwrap();
        // The app's own row is not kept.
        t.add("Device.X.Result.", &[("Status", "done")]);

        let back = Tree::new(SCHEMA).persist(&file);
        assert_eq!(back.rows("Device.X.Agent."), vec![a2.clone()]);
        assert_eq!(back.value(&a2, "Name"), "two");
        assert_eq!(back.value(&format!("{a2}Timer."), "Interval"), "30");
        assert_eq!(back.value(&format!("{a2}Option.1."), "Value"), "v");
        assert!(back.rows("Device.X.Result.").is_empty());

        // A deleted row's number is not given out again.
        let mut back = back;
        let (a3, _) = back.controller_add("Device.X.Agent.", &[]).unwrap();
        assert_eq!(a3, "Device.X.Agent.3.");
        let _ = std::fs::remove_dir_all(&dir);
    }
}
