//! Phase 2: ratatui key browser + connection manager.
//!
//! Tree keys: j/k move · Enter toggle/reload · r refresh · / filter · d delete ·
//! e edit (strings via $EDITOR — set `EDITOR="zed --wait"`) · c connections · q quit.
//! Picker keys: j/k move · Enter connect · a add · e edit · d remove · esc close.

use std::collections::{BTreeMap, HashSet};
use std::io::Write as _;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{anyhow, Result};
use crossterm::event::{Event, EventStream, KeyCode, KeyEventKind, KeyModifiers};
use futures::StreamExt;
use tokio::sync::mpsc;
use tokio::time::Instant;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Borders, Clear, List, ListItem, ListState, Paragraph, Scrollbar, ScrollbarOrientation,
    ScrollbarState, Wrap,
};
use ratatui::Frame;
use redis_zed_core::bullmq::{self, JobState, QueueStat};
use redis_zed_core::{Connections, RedisGateway, RedisValue, ValueResult};

pub async fn run(config: PathBuf) -> Result<()> {
    let conns = Connections::load(&config)?;
    let mut terminal = ratatui::init();
    let res = event_loop(&mut terminal, conns, config).await;
    ratatui::restore();
    res
}

/// Headless one-frame render against an in-memory backend. No TTY required.
pub async fn selftest(config: PathBuf) -> Result<()> {
    use ratatui::backend::TestBackend;
    use ratatui::Terminal;

    let conns = Connections::load(&config)?;
    if conns.connections.is_empty() {
        return Err(anyhow!("no connections in {}", config.display()));
    }
    let mut app = App::new(conns, config);
    app.connect(0).await;
    // Direct synchronous scan/get (bypasses the async worker used at runtime).
    if let Some(gw) = app.gw.as_mut() {
        let keys = gw.scan_all("*").await.unwrap_or_default();
        app.tree = Node::build(&keys);
        app.keys = keys;
    }
    // Expand every prefix so a leaf key is reachable for the render check.
    for k in app.keys.clone() {
        let mut p = String::new();
        for seg in k.split(':') {
            if !p.is_empty() {
                p.push(':');
            }
            p.push_str(seg);
            app.expanded.insert(p.clone());
        }
    }
    app.rebuild_visible();
    while app.current_key().is_none() && app.selected + 1 < app.rows.len() {
        app.selected += 1;
    }
    if let Some(key) = app.current_key() {
        if let Some(gw) = app.gw.as_mut() {
            app.value = gw.get_value(&key).await.ok();
        }
    }
    app.mode = Mode::Normal;

    let mut terminal = Terminal::new(TestBackend::new(90, 34))?;
    let dump = |terminal: &Terminal<TestBackend>| {
        let buf = terminal.backend().buffer();
        let area = *buf.area();
        for y in 0..area.height {
            let mut line = String::new();
            for x in 0..area.width {
                line.push_str(buf[(x, y)].symbol());
            }
            println!("{}", line.trim_end());
        }
    };

    terminal.draw(|f| app.render(f))?;
    dump(&terminal);

    // Also render the connection picker overlay when there's more than one.
    if app.conns.connections.len() > 1 {
        println!("\n--- connection picker ---");
        app.mode = Mode::ConnPicker;
        app.picker_sel = app.conns.connections.len() - 1;
        terminal.draw(|f| app.render(f))?;
        dump(&terminal);
    }

    // Render the add-connection form.
    println!("\n--- add connection form ---");
    app.form = Form { host: "185.10.20.11".into(), port: "6380".into(), db: "2".into(),
        password_env: "REDIS_PASSWORD".into(), tls: true, field: 2, ..Form::default() };
    app.mode = Mode::ConnForm;
    terminal.draw(|f| app.render(f))?;
    dump(&terminal);

    // BullMQ queue dashboard (direct sync load).
    app.mode = Mode::Normal;
    if let Some(gw) = app.gw.as_mut() {
        let names = bullmq::list_queues(gw, "bull").await.unwrap_or_default();
        let mut stats = Vec::new();
        for q in &names {
            if let Ok(s) = bullmq::queue_stats(gw, "bull", q).await {
                stats.push(s);
            }
        }
        app.queues = stats;
    }
    if !app.queues.is_empty() {
        println!("\n--- BullMQ queue dashboard ---");
        app.view = View::Queues;
        terminal.draw(|f| app.render(f))?;
        dump(&terminal);

        // Drill into failed jobs of the first queue.
        let q0 = app.queues[0].name.clone();
        if let Some(gw) = app.gw.as_mut() {
            let jobs = bullmq::job_ids(gw, "bull", &q0, JobState::Failed, 200).await.unwrap_or_default();
            let key = jobs.first().map(|id| bullmq::job_key("bull", &q0, id));
            app.drill = Some(Drill { queue: q0, state: JobState::Failed, jobs, j_sel: 0 });
            if let Some(k) = key {
                app.value = gw.get_value(&k).await.ok();
            }
        }
        println!("\n--- BullMQ drill: failed jobs + job hash ---");
        terminal.draw(|f| app.render(f))?;
        dump(&terminal);
    }
    Ok(())
}

async fn event_loop(
    terminal: &mut ratatui::DefaultTerminal,
    conns: Connections,
    config: PathBuf,
) -> Result<()> {
    let mut app = App::new(conns, config);
    let mut rx = app.results_rx.take().expect("results_rx");

    // One connection: connect straight away. Several: open the picker first.
    match app.conns.connections.len() {
        0 => return Err(anyhow!("no connections configured — copy .zed/connections.example.toml")),
        1 => {
            app.connect(0).await;
            if app.gw.is_some() {
                app.reload_keys();
            } else {
                // Failed to connect — open the connection page so it can be fixed.
                app.mode = Mode::ConnPicker;
            }
        }
        _ => app.mode = Mode::ConnPicker,
    }

    let mut events = EventStream::new();
    loop {
        terminal.draw(|f| app.render(f))?;
        if app.should_quit {
            break;
        }

        // Optional timers that must not borrow `app` across the select.
        let load_at = app.load_at;
        let scanning = app.scanning;

        tokio::select! {
            ev = events.next() => match ev {
                Some(Ok(Event::Key(k))) if k.kind == KeyEventKind::Press => {
                    let code = normalize_key(k.code, k.modifiers);
                    if let Some(Action::Edit { key, current }) = app.on_key(code).await {
                        ratatui::restore();
                        let edited = edit_in_editor(&current);
                        *terminal = ratatui::init();
                        match edited {
                            Ok(Some(new)) => app.apply_edit(&key, &new).await,
                            Ok(None) => app.status = "edit: unchanged".into(),
                            Err(e) => app.status = format!("editor: {e}"),
                        }
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(e)) => return Err(e.into()),
                None => break,
            },
            Some(msg) = rx.recv() => app.apply(msg),
            _ = sleep_opt(load_at) => app.fire_load(),
            _ = tick_if(scanning) => app.spinner_i = app.spinner_i.wrapping_add(1),
        }
    }
    Ok(())
}

/// Normalize Shift+letter to an uppercase char, so uppercase keybindings (Q,
/// D, R, G) work regardless of whether the terminal reports `Q` or `q`+SHIFT.
fn normalize_key(code: KeyCode, mods: KeyModifiers) -> KeyCode {
    if mods.contains(KeyModifiers::SHIFT) {
        if let KeyCode::Char(c) = code {
            return KeyCode::Char(c.to_ascii_uppercase());
        }
    }
    code
}

/// Sleep until `at`, or never if None (so this select branch stays pending).
async fn sleep_opt(at: Option<Instant>) {
    match at {
        Some(t) => tokio::time::sleep_until(t).await,
        None => std::future::pending().await,
    }
}

/// Tick every 100ms while scanning (drives the spinner), else pending.
async fn tick_if(scanning: bool) {
    if scanning {
        tokio::time::sleep(Duration::from_millis(100)).await
    } else {
        std::future::pending().await
    }
}

enum Mode {
    Normal,
    Filter,
    ConfirmDelete(String),
    ConnPicker,
    ConnForm,
    ConfirmRemoveConn(usize),
}

enum Action {
    Edit { key: String, current: String },
}

#[derive(PartialEq, Clone, Copy)]
enum Focus {
    Tree,
    Value,
}

/// Results from background Redis tasks, delivered to the event loop.
enum Msg {
    /// A page of keys from the streaming scan (None = scan finished).
    Scan { gen: u64, chunk: Option<Vec<String>> },
    ScanErr { gen: u64, err: String },
    /// A value fetched for a key.
    Value { gen: u64, res: Result<ValueResult, String> },
    /// BullMQ queue stats loaded.
    Queues { gen: u64, res: Result<Vec<QueueStat>, String> },
    /// Job ids for a drilled-into queue state.
    Jobs { gen: u64, jobs: Vec<String> },
}

#[derive(PartialEq, Clone, Copy)]
enum View {
    Keys,
    Queues,
}

/// Which state's jobs are being browsed inside a queue.
struct Drill {
    queue: String,
    state: JobState,
    jobs: Vec<String>,
    j_sel: usize,
}

/// Prefix-tree node. Keys split on ':' — `bull:image-index:foo` nests three deep.
#[derive(Default)]
struct Node {
    children: BTreeMap<String, Node>,
    is_key: bool,   // a key exists exactly at this path
    count: usize,   // total leaf keys in this subtree
}

impl Node {
    fn build(keys: &[String]) -> Self {
        let mut root = Node::default();
        root.add_keys(keys);
        root
    }

    /// Insert more keys into the tree (used by the streaming background scan).
    fn add_keys(&mut self, keys: &[String]) {
        for k in keys {
            let mut cur = &mut *self;
            for seg in k.split(':') {
                cur = cur.children.entry(seg.to_string()).or_default();
                cur.count += 1;
            }
            cur.is_key = true;
        }
    }

    /// Flatten into visible rows, descending only into expanded nodes.
    fn flatten(&self, prefix: &str, depth: u16, expanded: &HashSet<String>, out: &mut Vec<Row>) {
        for (seg, child) in &self.children {
            let full = if prefix.is_empty() { seg.clone() } else { format!("{prefix}:{seg}") };
            let has_children = !child.children.is_empty();
            out.push(Row {
                depth,
                label: seg.clone(),
                full: full.clone(),
                is_key: child.is_key,
                has_children,
                count: child.count,
            });
            if has_children && expanded.contains(&full) {
                child.flatten(&full, depth + 1, expanded, out);
            }
        }
    }
}

/// One visible line in the tree.
struct Row {
    depth: u16,
    label: String,
    full: String,
    is_key: bool,
    has_children: bool,
    count: usize,
}

/// Add/edit connection form. Fill `url` OR the discrete host/port/db fields.
#[derive(Default)]
struct Form {
    editing: Option<usize>, // None = adding
    name: String,
    url: String,
    host: String,
    port: String,
    db: String,
    username: String,
    password: String,
    password_env: String,
    tls: bool,
    field: usize, // index into FORM_LABELS
}

const FORM_LABELS: [&str; 9] =
    ["name", "url", "host", "port", "db", "username", "password", "password_env", "tls"];
const TLS_FIELD: usize = 8;

impl Form {
    /// Mutable ref to the active text field, or None when `tls` (a toggle) is active.
    fn active_text(&mut self) -> Option<&mut String> {
        Some(match self.field {
            0 => &mut self.name,
            1 => &mut self.url,
            2 => &mut self.host,
            3 => &mut self.port,
            4 => &mut self.db,
            5 => &mut self.username,
            6 => &mut self.password,
            7 => &mut self.password_env,
            _ => return None, // 8 = tls
        })
    }

    fn from_connection(idx: usize, c: &redis_zed_core::Connection) -> Self {
        Self {
            editing: Some(idx),
            name: c.name.clone(),
            url: c.url.clone().unwrap_or_default(),
            host: c.host.clone().unwrap_or_default(),
            port: c.port.map(|p| p.to_string()).unwrap_or_default(),
            db: c.db.map(|d| d.to_string()).unwrap_or_default(),
            username: c.username.clone().unwrap_or_default(),
            password: c.password.clone().unwrap_or_default(),
            password_env: c.password_env.clone().unwrap_or_default(),
            tls: c.tls.unwrap_or(false),
            field: 0,
        }
    }
}

/// Turn a raw redis-rs error into a short, actionable message.
fn friendly_error(err: &str) -> String {
    if err.contains("Authentication required") || err.contains("NOAUTH") {
        "authentication required — set a password (field or password_env)".into()
    } else if err.contains("WRONGPASS") || err.contains("invalid username-password") {
        "wrong username or password".into()
    } else if err.contains("timed out") {
        "connection timed out — check host/port, and whether TLS is needed".into()
    } else if err.contains("Connection refused") {
        "connection refused — is the host/port right and the server up?".into()
    } else if err.to_lowercase().contains("dns") || err.contains("failed to lookup") {
        "host not found — check the hostname".into()
    } else {
        err.to_string()
    }
}

fn opt(s: &str) -> Option<String> {
    let t = s.trim();
    if t.is_empty() {
        None
    } else {
        Some(t.to_string())
    }
}

struct App {
    conns: Connections,
    config: PathBuf,
    conn_idx: Option<usize>,
    gw: Option<RedisGateway>,
    pattern: String,
    keys: Vec<String>,
    tree: Node,
    expanded: HashSet<String>,
    rows: Vec<Row>,
    selected: usize,
    value: Option<ValueResult>,
    focus: Focus,
    value_scroll: u16,
    mode: Mode,
    input: String,
    picker_sel: usize,
    form: Form,
    status: String,
    error: Option<String>,
    should_quit: bool,

    // Async plumbing: background tasks send results here; the loop drains rx.
    results_tx: mpsc::UnboundedSender<Msg>,
    results_rx: Option<mpsc::UnboundedReceiver<Msg>>,
    scan_gen: u64,
    value_gen: u64,
    scanning: bool,
    spinner_i: usize,
    /// Debounce: fetch the selected value only after navigation settles.
    load_at: Option<Instant>,
    pending_key: Option<String>,

    // BullMQ queue mode.
    view: View,
    prefix: String,
    queues: Vec<QueueStat>,
    q_sel: usize,
    q_gen: u64,
    q_loading: bool,
    drill: Option<Drill>,
}

const DEBOUNCE: Duration = Duration::from_millis(80);
const SPINNER: [&str; 10] = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"];

impl App {
    fn new(conns: Connections, config: PathBuf) -> Self {
        let (results_tx, results_rx) = mpsc::unbounded_channel();
        Self {
            results_tx,
            results_rx: Some(results_rx),
            scan_gen: 0,
            value_gen: 0,
            scanning: false,
            spinner_i: 0,
            load_at: None,
            pending_key: None,
            view: View::Keys,
            prefix: bullmq::DEFAULT_PREFIX.to_string(),
            queues: Vec::new(),
            q_sel: 0,
            q_gen: 0,
            q_loading: false,
            drill: None,
            conns,
            config,
            conn_idx: None,
            gw: None,
            pattern: "*".into(),
            keys: Vec::new(),
            tree: Node::default(),
            expanded: HashSet::new(),
            rows: Vec::new(),
            selected: 0,
            value: None,
            focus: Focus::Tree,
            value_scroll: 0,
            mode: Mode::Normal,
            input: String::new(),
            picker_sel: 0,
            form: Form::default(),
            status: "not connected".into(),
            error: None,
            should_quit: false,
        }
    }

    fn conn_name(&self) -> &str {
        self.conn_idx
            .and_then(|i| self.conns.connections.get(i))
            .map(|c| c.name.as_str())
            .unwrap_or("—")
    }

    /// Connect to connection `idx`. On failure the gateway is left untouched.
    async fn connect(&mut self, idx: usize) {
        let Some(conn) = self.conns.connections.get(idx) else {
            self.status = "no such connection".into();
            return;
        };
        let name = conn.name.clone();
        let info = match self.conns.resolve(Some(&name)) {
            Ok(i) => i,
            Err(e) => {
                self.fail_connect(&name, e.to_string());
                return;
            }
        };
        match RedisGateway::connect_info(info).await {
            Ok(gw) => {
                self.gw = Some(gw);
                self.conn_idx = Some(idx);
                self.error = None;
                self.status = format!("connected: {name}");
            }
            Err(e) => self.fail_connect(&name, e.to_string()),
        }
    }

    /// A connection attempt failed: drop stale state and remember the error so
    /// the connection page can show it.
    fn fail_connect(&mut self, name: &str, err: String) {
        self.gw = None;
        self.keys.clear();
        self.rows.clear();
        self.value = None;
        let msg = format!("{name}: {}", friendly_error(&err));
        self.status = format!("connect failed — {msg}");
        self.error = Some(msg);
    }

    /// Kick off a background streaming scan; keys arrive as `Msg::Scan` chunks.
    fn reload_keys(&mut self) {
        let Some(gw) = self.gw.as_ref() else {
            self.status = "not connected".into();
            return;
        };
        self.scan_gen += 1;
        let gen = self.scan_gen;
        self.scanning = true;
        self.keys.clear();
        self.tree = Node::default();
        self.rows.clear();
        self.selected = 0;
        self.value = None;
        self.status = "scanning…".into();

        let mut con = gw.clone_conn();
        let pattern = self.pattern.clone();
        let tx = self.results_tx.clone();
        tokio::spawn(async move {
            let mut cursor = "0".to_string();
            loop {
                let r: redis::RedisResult<(String, Vec<String>)> = redis::cmd("SCAN")
                    .arg(&cursor)
                    .arg("MATCH")
                    .arg(&pattern)
                    .arg("COUNT")
                    .arg(1000)
                    .query_async(&mut con)
                    .await;
                match r {
                    Ok((next, keys)) => {
                        if tx.send(Msg::Scan { gen, chunk: Some(keys) }).is_err() {
                            return;
                        }
                        if next == "0" {
                            break;
                        }
                        cursor = next;
                    }
                    Err(e) => {
                        let _ = tx.send(Msg::ScanErr { gen, err: e.to_string() });
                        return;
                    }
                }
            }
            let _ = tx.send(Msg::Scan { gen, chunk: None });
        });
    }

    fn rebuild_visible(&mut self) {
        let mut rows = Vec::new();
        self.tree.flatten("", 0, &self.expanded, &mut rows);
        self.rows = rows;
    }

    fn current_key(&self) -> Option<String> {
        match self.rows.get(self.selected) {
            Some(r) if r.is_key => Some(r.full.clone()),
            _ => None,
        }
    }

    /// Arm the debounce: the selected value loads once navigation settles.
    fn schedule_load(&mut self) {
        self.pending_key = self.current_key();
        match self.pending_key {
            // Groups have no value — clear immediately, no round-trip.
            None => {
                self.value = None;
                self.load_at = None;
            }
            Some(_) => self.load_at = Some(Instant::now() + DEBOUNCE),
        }
    }

    /// Debounce fired: fetch the pending value in the background.
    fn fire_load(&mut self) {
        self.load_at = None;
        let Some(key) = self.pending_key.clone() else {
            self.value = None;
            return;
        };
        let Some(gw) = self.gw.as_ref() else { return };
        self.value_gen += 1;
        let gen = self.value_gen;
        let mut g = gw.clone_gateway();
        let tx = self.results_tx.clone();
        tokio::spawn(async move {
            let res = g.get_value(&key).await.map_err(|e| e.to_string());
            let _ = tx.send(Msg::Value { gen, res });
        });
    }

    /// Load a specific key's value (used for job hashes in queue mode).
    fn schedule_load_key(&mut self, key: Option<String>) {
        self.pending_key = key;
        match self.pending_key {
            None => {
                self.value = None;
                self.load_at = None;
            }
            Some(_) => self.load_at = Some(Instant::now() + DEBOUNCE),
        }
    }

    /// Background-load BullMQ queue stats.
    fn load_queues(&mut self) {
        let Some(gw) = self.gw.as_ref() else {
            self.status = "not connected".into();
            return;
        };
        self.q_gen += 1;
        let gen = self.q_gen;
        self.q_loading = true;
        self.status = "refreshing queues…".into();
        let mut g = gw.clone_gateway();
        let prefix = self.prefix.clone();
        let tx = self.results_tx.clone();
        tokio::spawn(async move {
            let res = async {
                let names = bullmq::list_queues(&mut g, &prefix).await?;
                let mut stats = Vec::new();
                for q in names {
                    stats.push(bullmq::queue_stats(&mut g, &prefix, &q).await?);
                }
                Ok::<_, anyhow::Error>(stats)
            }
            .await
            .map_err(|e| e.to_string());
            let _ = tx.send(Msg::Queues { gen, res });
        });
    }

    /// Background-load job ids for the current drill.
    fn load_jobs(&mut self) {
        let (Some(gw), Some(drill)) = (self.gw.as_ref(), self.drill.as_ref()) else { return };
        self.q_gen += 1;
        let gen = self.q_gen;
        self.status = format!("refreshing {}/{}…", drill.queue, drill.state.label());
        let mut g = gw.clone_gateway();
        let (prefix, queue, state) = (self.prefix.clone(), drill.queue.clone(), drill.state);
        let tx = self.results_tx.clone();
        tokio::spawn(async move {
            let jobs = bullmq::job_ids(&mut g, &prefix, &queue, state, 200).await.unwrap_or_default();
            let _ = tx.send(Msg::Jobs { gen, jobs });
        });
    }

    /// Load the currently-selected job's hash into the value pane.
    fn drill_load_job(&mut self) {
        let key = match &self.drill {
            Some(d) => d
                .jobs
                .get(d.j_sel)
                .map(|id| bullmq::job_key(&self.prefix, &d.queue, id)),
            None => None,
        };
        self.schedule_load_key(key);
    }

    /// Enter a queue's state and list its jobs.
    fn drill_state(&mut self, state: JobState) {
        let Some(q) = self.queues.get(self.q_sel) else { return };
        self.drill = Some(Drill { queue: q.name.clone(), state, jobs: Vec::new(), j_sel: 0 });
        self.focus = Focus::Tree;
        self.value = None;
        self.status = format!("{}/{}", self.drill.as_ref().unwrap().queue, state.label());
        self.load_jobs();
    }

    /// Remove or (best-effort) retry the selected job, then refresh the list.
    fn drill_action(&mut self, retry: bool) {
        let (Some(gw), Some(d)) = (self.gw.as_ref(), self.drill.as_ref()) else { return };
        let Some(id) = d.jobs.get(d.j_sel).cloned() else {
            self.status = "no job selected".into();
            return;
        };
        if retry && d.state != JobState::Failed {
            self.status = "retry is only for failed jobs".into();
            return;
        }
        self.q_gen += 1;
        let gen = self.q_gen;
        let mut g = gw.clone_gateway();
        let (prefix, queue, state) = (self.prefix.clone(), d.queue.clone(), d.state);
        let tx = self.results_tx.clone();
        self.status = if retry { format!("retrying {id}…") } else { format!("removing {id}…") };
        tokio::spawn(async move {
            let _ = if retry {
                bullmq::retry_job(&mut g, &prefix, &queue, &id).await
            } else {
                bullmq::remove_job(&mut g, &prefix, &queue, state, &id).await
            };
            let jobs = bullmq::job_ids(&mut g, &prefix, &queue, state, 200).await.unwrap_or_default();
            let _ = tx.send(Msg::Jobs { gen, jobs });
        });
    }

    /// Apply a background-task result to the UI state.
    fn apply(&mut self, msg: Msg) {
        match msg {
            Msg::Queues { gen, res } if gen == self.q_gen => {
                self.q_loading = false;
                match res {
                    Ok(list) => {
                        self.queues = list;
                        self.q_sel = self.q_sel.min(self.queues.len().saturating_sub(1));
                        self.status = format!("{} queues", self.queues.len());
                    }
                    Err(e) => self.status = format!("queues failed: {e}"),
                }
            }
            Msg::Jobs { gen, jobs } if gen == self.q_gen => {
                if let Some(d) = self.drill.as_mut() {
                    d.jobs = jobs;
                    d.j_sel = 0;
                    d.j_sel = d.j_sel.min(d.jobs.len().saturating_sub(1));
                }
                if let Some(d) = self.drill.as_ref() {
                    self.status = format!("{}/{} · {} jobs", d.queue, d.state.label(), d.jobs.len());
                }
                self.drill_load_job();
            }
            Msg::Scan { gen, chunk } if gen == self.scan_gen => match chunk {
                Some(keys) => {
                    self.tree.add_keys(&keys);
                    self.keys.extend(keys);
                    self.rebuild_visible();
                    self.status = format!("scanning… {} keys", self.keys.len());
                }
                None => {
                    self.scanning = false;
                    self.status = format!("{} keys · {}", self.keys.len(), self.conn_name());
                    self.schedule_load();
                }
            },
            Msg::ScanErr { gen, err } if gen == self.scan_gen => {
                self.scanning = false;
                self.status = format!("scan failed: {err}");
            }
            Msg::Value { gen, res, .. } if gen == self.value_gen => {
                self.value_scroll = 0;
                match res {
                    Ok(v) => self.value = Some(v),
                    Err(e) => {
                        self.value = None;
                        self.status = format!("get failed: {e}");
                    }
                }
            }
            _ => {} // stale generation — ignore
        }
    }

    fn move_sel(&mut self, delta: isize) {
        if self.rows.is_empty() {
            return;
        }
        let len = self.rows.len() as isize;
        self.selected = (self.selected as isize + delta).clamp(0, len - 1) as usize;
        self.schedule_load();
    }

    fn toggle(&mut self) {
        let Some(row) = self.rows.get(self.selected) else { return };
        if row.has_children {
            let full = row.full.clone();
            if !self.expanded.remove(&full) {
                self.expanded.insert(full);
            }
            self.rebuild_visible();
            self.selected = self.selected.min(self.rows.len().saturating_sub(1));
        } else if row.is_key {
            self.schedule_load();
        }
    }

    async fn apply_edit(&mut self, key: &str, new: &str) {
        let res = match self.gw.as_mut() {
            Some(gw) => gw.set_string(key, new).await,
            None => return,
        };
        match res {
            Ok(()) => {
                self.status = format!("saved {key}");
                self.schedule_load();
            }
            Err(e) => self.status = format!("save failed: {e}"),
        }
    }

    fn save_conns(&mut self) {
        match self.conns.save(&self.config) {
            Ok(()) => self.status = "connections saved".into(),
            Err(e) => self.status = format!("save failed: {e}"),
        }
    }

    async fn on_key(&mut self, code: KeyCode) -> Option<Action> {
        match &self.mode {
            Mode::Filter => self.on_filter_key(code).await,
            Mode::ConfirmDelete(_) => self.on_confirm_delete_key(code).await,
            Mode::ConnPicker => self.on_picker_key(code).await,
            Mode::ConnForm => self.on_form_key(code),
            Mode::ConfirmRemoveConn(_) => self.on_confirm_remove_key(code),
            Mode::Normal => {
                return if self.view == View::Queues {
                    self.on_queues_key(code)
                } else {
                    self.on_normal_key(code).await
                }
            }
        }
        None
    }

    fn on_queues_key(&mut self, code: KeyCode) -> Option<Action> {
        // Drilled into a queue state: browse/inspect/act on jobs.
        if self.drill.is_some() {
            // Value pane focused → scroll the job hash.
            if self.focus == Focus::Value {
                match code {
                    KeyCode::Char('j') | KeyCode::Down => self.value_scroll = self.value_scroll.saturating_add(1),
                    KeyCode::Char('k') | KeyCode::Up => self.value_scroll = self.value_scroll.saturating_sub(1),
                    KeyCode::PageDown => self.value_scroll = self.value_scroll.saturating_add(15),
                    KeyCode::PageUp => self.value_scroll = self.value_scroll.saturating_sub(15),
                    KeyCode::Char('g') | KeyCode::Home => self.value_scroll = 0,
                    KeyCode::Char('G') | KeyCode::End => self.value_scroll = u16::MAX,
                    KeyCode::Tab | KeyCode::Esc => self.focus = Focus::Tree,
                    _ => {}
                }
                return None;
            }
            match code {
                KeyCode::Tab => self.focus = Focus::Value,
                KeyCode::Char('j') | KeyCode::Down => {
                    if let Some(d) = self.drill.as_mut() {
                        if d.j_sel + 1 < d.jobs.len() {
                            d.j_sel += 1;
                        }
                    }
                    self.drill_load_job();
                }
                KeyCode::Char('k') | KeyCode::Up => {
                    if let Some(d) = self.drill.as_mut() {
                        d.j_sel = d.j_sel.saturating_sub(1);
                    }
                    self.drill_load_job();
                }
                KeyCode::Char('x') => self.drill_action(false),
                KeyCode::Char('R') => self.drill_action(true),
                KeyCode::Char('r') => self.load_jobs(),
                KeyCode::Esc | KeyCode::Char('h') | KeyCode::Left => {
                    self.drill = None;
                    self.value = None;
                }
                KeyCode::Char('q') => self.should_quit = true,
                _ => {}
            }
            return None;
        }

        // Queue dashboard.
        match code {
            KeyCode::Char('j') | KeyCode::Down => {
                if self.q_sel + 1 < self.queues.len() {
                    self.q_sel += 1;
                }
            }
            KeyCode::Char('k') | KeyCode::Up => self.q_sel = self.q_sel.saturating_sub(1),
            KeyCode::Char('f') => self.drill_state(JobState::Failed),
            KeyCode::Char('a') => self.drill_state(JobState::Active),
            KeyCode::Char('w') => self.drill_state(JobState::Waiting),
            KeyCode::Char('c') => self.drill_state(JobState::Completed),
            KeyCode::Char('d') => self.drill_state(JobState::Delayed),
            KeyCode::Char('i') => self.drill_state(JobState::Prioritized),
            KeyCode::Char('p') => self.drill_state(JobState::Paused),
            KeyCode::Char('r') => self.load_queues(),
            KeyCode::Char('Q') | KeyCode::Esc => self.view = View::Keys,
            KeyCode::Char('q') => self.should_quit = true,
            _ => {}
        }
        None
    }

    async fn on_filter_key(&mut self, code: KeyCode) {
        match code {
            KeyCode::Enter => {
                self.pattern = if self.input.is_empty() { "*".into() } else { self.input.clone() };
                self.mode = Mode::Normal;
                self.reload_keys();
            }
            KeyCode::Esc => self.mode = Mode::Normal,
            KeyCode::Backspace => {
                self.input.pop();
            }
            KeyCode::Char(c) => self.input.push(c),
            _ => {}
        }
    }

    async fn on_confirm_delete_key(&mut self, code: KeyCode) {
        let Mode::ConfirmDelete(key) = &self.mode else { return };
        let key = key.clone();
        match code {
            KeyCode::Char('y') | KeyCode::Char('Y') => {
                let res = match self.gw.as_mut() {
                    Some(gw) => gw.delete_keys(&[key.clone()]).await,
                    None => return,
                };
                match res {
                    Ok(n) => self.status = format!("deleted {n} ({key})"),
                    Err(e) => self.status = format!("delete failed: {e}"),
                }
                self.mode = Mode::Normal;
                self.reload_keys();
            }
            _ => {
                self.mode = Mode::Normal;
                self.status = "delete cancelled".into();
            }
        }
    }

    async fn on_picker_key(&mut self, code: KeyCode) {
        let n = self.conns.connections.len();
        match code {
            KeyCode::Char('j') | KeyCode::Down => {
                if n > 0 {
                    self.picker_sel = (self.picker_sel + 1).min(n - 1);
                }
            }
            KeyCode::Char('k') | KeyCode::Up => {
                self.picker_sel = self.picker_sel.saturating_sub(1);
            }
            KeyCode::Enter => {
                if n > 0 {
                    self.connect(self.picker_sel).await;
                    if self.gw.is_some() {
                        self.mode = Mode::Normal;
                        self.selected = 0;
                        self.reload_keys();
                    }
                }
            }
            KeyCode::Char('a') => {
                self.form = Form { url: "redis://localhost:6379".into(), ..Form::default() };
                self.mode = Mode::ConnForm;
            }
            KeyCode::Char('e') => {
                if let Some(c) = self.conns.connections.get(self.picker_sel) {
                    self.form = Form::from_connection(self.picker_sel, c);
                    self.mode = Mode::ConnForm;
                }
            }
            KeyCode::Char('d') | KeyCode::Char('x') => {
                if self.picker_sel < n {
                    self.mode = Mode::ConfirmRemoveConn(self.picker_sel);
                }
            }
            KeyCode::Esc => {
                if self.gw.is_some() {
                    self.mode = Mode::Normal;
                } else {
                    self.should_quit = true;
                }
            }
            KeyCode::Char('q') => self.should_quit = true,
            _ => {}
        }
    }

    fn on_form_key(&mut self, code: KeyCode) {
        let n = FORM_LABELS.len();
        match code {
            KeyCode::Tab | KeyCode::Down => self.form.field = (self.form.field + 1) % n,
            KeyCode::BackTab | KeyCode::Up => self.form.field = (self.form.field + n - 1) % n,
            // Space toggles the tls field; elsewhere it's a normal character.
            KeyCode::Char(' ') if self.form.field == TLS_FIELD => self.form.tls = !self.form.tls,
            KeyCode::Char(c) => {
                if let Some(s) = self.form.active_text() {
                    s.push(c);
                }
            }
            KeyCode::Backspace => {
                if let Some(s) = self.form.active_text() {
                    s.pop();
                }
            }
            KeyCode::Enter => self.save_form(),
            KeyCode::Esc => self.mode = Mode::ConnPicker,
            _ => {}
        }
    }

    fn save_form(&mut self) {
        use redis_zed_core::Connection;
        let name = self.form.name.trim().to_string();
        if name.is_empty() {
            self.status = "name required".into();
            return;
        }
        let conn = if !self.form.url.trim().is_empty() {
            Connection { name: name.clone(), url: opt(&self.form.url), ..Default::default() }
        } else {
            if self.form.host.trim().is_empty() {
                self.status = "need a url or a host".into();
                return;
            }
            let port = match self.form.port.trim() {
                "" => None,
                p => match p.parse::<u16>() {
                    Ok(v) => Some(v),
                    Err(_) => {
                        self.status = "port must be a number".into();
                        return;
                    }
                },
            };
            let db = match self.form.db.trim() {
                "" => None,
                d => match d.parse::<i64>() {
                    Ok(v) => Some(v),
                    Err(_) => {
                        self.status = "db must be a number".into();
                        return;
                    }
                },
            };
            Connection {
                name: name.clone(),
                url: None,
                host: opt(&self.form.host),
                port,
                db,
                username: opt(&self.form.username),
                password: opt(&self.form.password),
                password_env: opt(&self.form.password_env),
                tls: Some(self.form.tls),
                ..Default::default()
            }
        };
        // If editing renamed a connection, drop the old entry.
        if let Some(i) = self.form.editing {
            if let Some(old) = self.conns.connections.get(i) {
                if old.name != name {
                    let old_name = old.name.clone();
                    self.conns.remove(&old_name);
                }
            }
        }
        self.conns.upsert_conn(conn);
        self.save_conns();
        self.picker_sel = self
            .conns
            .connections
            .iter()
            .position(|c| c.name == name)
            .unwrap_or(0);
        self.mode = Mode::ConnPicker;
    }

    fn on_confirm_remove_key(&mut self, code: KeyCode) {
        let Mode::ConfirmRemoveConn(idx) = self.mode else { return };
        match code {
            KeyCode::Char('y') | KeyCode::Char('Y') => {
                if let Some(c) = self.conns.connections.get(idx) {
                    let name = c.name.clone();
                    self.conns.remove(&name);
                    self.save_conns();
                    // If we removed the active connection, mark disconnected.
                    if self.conn_idx == Some(idx) {
                        self.gw = None;
                        self.conn_idx = None;
                    }
                }
                self.picker_sel = self
                    .picker_sel
                    .min(self.conns.connections.len().saturating_sub(1));
                self.mode = Mode::ConnPicker;
            }
            _ => self.mode = Mode::ConnPicker,
        }
    }

    async fn on_normal_key(&mut self, code: KeyCode) -> Option<Action> {
        // Tab switches which pane the movement keys drive.
        if code == KeyCode::Tab || code == KeyCode::BackTab {
            self.focus = if self.focus == Focus::Tree { Focus::Value } else { Focus::Tree };
            return None;
        }
        // When the value pane is focused, movement scrolls it.
        if self.focus == Focus::Value {
            match code {
                KeyCode::Char('j') | KeyCode::Down => self.value_scroll = self.value_scroll.saturating_add(1),
                KeyCode::Char('k') | KeyCode::Up => self.value_scroll = self.value_scroll.saturating_sub(1),
                KeyCode::PageDown | KeyCode::Char('f') => self.value_scroll = self.value_scroll.saturating_add(15),
                KeyCode::PageUp | KeyCode::Char('b') => self.value_scroll = self.value_scroll.saturating_sub(15),
                KeyCode::Char('g') | KeyCode::Home => self.value_scroll = 0,
                KeyCode::Char('G') | KeyCode::End => self.value_scroll = u16::MAX, // clamped at render
                KeyCode::Char('q') | KeyCode::Esc => self.focus = Focus::Tree,
                KeyCode::Char('e') => return self.edit_action(),
                _ => {}
            }
            return None;
        }
        match code {
            KeyCode::Char('q') | KeyCode::Esc => self.should_quit = true,
            KeyCode::Char('j') | KeyCode::Down => self.move_sel(1),
            KeyCode::Char('k') | KeyCode::Up => self.move_sel(-1),
            KeyCode::PageDown | KeyCode::Char('f') => self.move_sel(15),
            KeyCode::PageUp | KeyCode::Char('b') => self.move_sel(-15),
            KeyCode::Char('g') | KeyCode::Home => {
                self.selected = 0;
                self.schedule_load();
            }
            KeyCode::Char('G') | KeyCode::End => {
                self.selected = self.rows.len().saturating_sub(1);
                self.schedule_load();
            }
            KeyCode::Enter | KeyCode::Char(' ') => self.toggle(),
            KeyCode::Char('r') => self.reload_keys(),
            KeyCode::Char('Q') => {
                self.view = View::Queues;
                self.drill = None;
                self.value = None;
                self.load_queues();
            }
            KeyCode::Char('c') => {
                self.picker_sel = self.conn_idx.unwrap_or(0);
                self.mode = Mode::ConnPicker;
            }
            KeyCode::Char('/') => {
                self.input.clear();
                self.mode = Mode::Filter;
            }
            KeyCode::Char('d') => {
                if let Some(k) = self.current_key() {
                    self.mode = Mode::ConfirmDelete(k);
                } else {
                    self.status = "select a key to delete".into();
                }
            }
            KeyCode::Char('e') => return self.edit_action(),
            _ => {}
        }
        None
    }

    fn edit_action(&mut self) -> Option<Action> {
        if let (Some(k), Some(v)) = (self.current_key(), &self.value) {
            if let RedisValue::String { value } = &v.value {
                return Some(Action::Edit { key: k, current: value.clone() });
            }
            self.status = "edit: strings only in v1".into();
        } else {
            self.status = "select a string key to edit".into();
        }
        None
    }

    fn render(&mut self, f: &mut Frame) {
        let root = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Min(0), Constraint::Length(1)])
            .split(f.area());
        let panes = Layout::default()
            .direction(Direction::Horizontal)
            .constraints([Constraint::Percentage(42), Constraint::Percentage(58)])
            .split(root[0]);

        match self.view {
            View::Keys => {
                self.render_tree(f, panes[0]);
                self.render_value(f, panes[1]);
            }
            View::Queues => {
                if self.drill.is_some() {
                    self.render_job_list(f, panes[0]);
                    self.render_value(f, panes[1]);
                } else {
                    self.render_queue_list(f, panes[0]);
                    self.render_queue_detail(f, panes[1]);
                }
            }
        }
        self.render_status(f, root[1]);

        match &self.mode {
            Mode::ConnPicker => self.render_picker(f),
            Mode::ConnForm => self.render_form(f),
            Mode::ConfirmRemoveConn(idx) => self.render_confirm_remove(f, *idx),
            _ => {}
        }
    }

    fn render_queue_list(&self, f: &mut Frame, area: Rect) {
        let items: Vec<ListItem> = self
            .queues
            .iter()
            .map(|q| {
                let mut spans = vec![Span::styled(
                    format!("{:<20}", q.name),
                    Style::default().add_modifier(Modifier::BOLD),
                )];
                let mut chip = |label: &str, n: i64, color: Color| {
                    if n > 0 {
                        spans.push(Span::styled(
                            format!("{label} {n}  "),
                            Style::default().fg(color),
                        ));
                    }
                };
                chip("fail", q.failed, Color::Red);
                chip("actv", q.active, Color::Yellow);
                chip("wait", q.waiting, Color::Blue);
                chip("dlyd", q.delayed, Color::Magenta);
                if q.paused {
                    spans.push(Span::styled("paused", Style::default().fg(Color::LightRed)));
                }
                ListItem::new(Line::from(spans))
            })
            .collect();
        let title = if self.q_loading {
            format!(" queues  {} ", SPINNER[self.spinner_i % SPINNER.len()])
        } else {
            format!(" queues ({}) ", self.queues.len())
        };
        let list = List::new(items)
            .block(self.pane_block(title, Focus::Tree))
            .highlight_style(Style::default().bg(Color::Blue).add_modifier(Modifier::BOLD))
            .highlight_symbol("› ");
        let mut state = ListState::default();
        if !self.queues.is_empty() {
            state.select(Some(self.q_sel.min(self.queues.len() - 1)));
        }
        f.render_stateful_widget(list, area, &mut state);
    }

    fn render_queue_detail(&self, f: &mut Frame, area: Rect) {
        let Some(q) = self.queues.get(self.q_sel) else {
            let p = Paragraph::new(Line::from(Span::styled(
                if self.q_loading { "loading queues…" } else { "no BullMQ queues found" },
                Style::default().fg(Color::DarkGray),
            )))
            .block(Block::default().borders(Borders::ALL).title(" queue "));
            f.render_widget(p, area);
            return;
        };
        let row = |label: &str, n: i64, color: Color, key: &str| {
            Line::from(vec![
                Span::styled(format!("  {key} "), Style::default().fg(Color::DarkGray)),
                Span::styled(format!("{label:<12}"), Style::default().fg(color)),
                Span::styled(n.to_string(), Style::default().add_modifier(Modifier::BOLD)),
            ])
        };
        let mut lines = vec![
            Line::from(Span::styled(
                q.name.clone(),
                Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
            )),
            Line::from(Span::styled(
                if q.paused { "PAUSED" } else { "running" },
                Style::default().fg(if q.paused { Color::LightRed } else { Color::Green }),
            )),
            Line::from(""),
            row("failed", q.failed, Color::Red, "f"),
            row("active", q.active, Color::Yellow, "a"),
            row("waiting", q.waiting, Color::Blue, "w"),
            row("delayed", q.delayed, Color::Magenta, "d"),
            row("prioritized", q.prioritized, Color::Cyan, "i"),
            row("completed", q.completed, Color::Green, "c"),
            Line::from(""),
            Line::from(Span::styled(
                "press the letter to browse a state's jobs",
                Style::default().fg(Color::DarkGray),
            )),
        ];
        lines.push(Line::from(Span::styled(
            format!("total (excl. completed): {}", q.total() - q.completed),
            Style::default().fg(Color::Gray),
        )));
        f.render_widget(
            Paragraph::new(lines).block(self.pane_block(" queue ".into(), Focus::Value)),
            area,
        );
    }

    fn render_job_list(&self, f: &mut Frame, area: Rect) {
        let Some(d) = self.drill.as_ref() else { return };
        let items: Vec<ListItem> = d.jobs.iter().map(|id| ListItem::new(format!("  {id}"))).collect();
        let title = format!(" {}/{} ({} jobs) ", d.queue, d.state.label(), d.jobs.len());
        let list = List::new(items)
            .block(self.pane_block(title, Focus::Tree))
            .highlight_style(Style::default().bg(Color::Blue).add_modifier(Modifier::BOLD))
            .highlight_symbol("› ");
        let mut state = ListState::default();
        if !d.jobs.is_empty() {
            state.select(Some(d.j_sel.min(d.jobs.len() - 1)));
        }
        f.render_stateful_widget(list, area, &mut state);
    }

    /// Border style: bright when this pane has focus.
    fn pane_block(&self, title: String, pane: Focus) -> Block<'static> {
        let focused = self.focus == pane;
        let border = if focused { Color::Cyan } else { Color::DarkGray };
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(border))
            .title(Span::styled(
                title,
                Style::default().fg(if focused { Color::Cyan } else { Color::Gray }),
            ))
    }

    fn render_tree(&self, f: &mut Frame, area: Rect) {
        let total = self.rows.len();
        // Viewport windowing: only build ListItems for rows actually on screen,
        // so a 40k-key tree costs ~one screenful per frame, not 40k.
        let view_h = area.height.saturating_sub(2).max(1) as usize; // minus borders
        let start = if total <= view_h {
            0
        } else {
            let half = view_h / 2;
            self.selected.saturating_sub(half).min(total - view_h)
        };
        let end = (start + view_h).min(total);

        let items: Vec<ListItem> = self.rows[start..end]
            .iter()
            .map(|r| {
                let indent = "  ".repeat(r.depth as usize);
                if r.has_children {
                    let mark = if self.expanded.contains(&r.full) { "▾" } else { "▸" };
                    Line::from(vec![
                        Span::raw(indent),
                        Span::styled(
                            format!("{mark} {} ", r.label),
                            Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD),
                        ),
                        Span::styled(format!("({})", r.count), Style::default().fg(Color::DarkGray)),
                    ])
                } else {
                    // Leaf key (may share its path with a parent, hence indent).
                    Line::from(vec![Span::raw(format!("{indent}  {}", r.label))])
                }
            })
            .map(ListItem::new)
            .collect();

        let list = List::new(items)
            .block(self.pane_block(format!(" keys ({total}) "), Focus::Tree))
            .highlight_style(Style::default().bg(Color::Blue).add_modifier(Modifier::BOLD))
            .highlight_symbol("› ");
        let mut state = ListState::default();
        if total > 0 {
            state.select(Some(self.selected - start));
        }
        f.render_stateful_widget(list, area, &mut state);

        if total > view_h {
            let mut sb = ScrollbarState::new(total).position(self.selected);
            f.render_stateful_widget(
                Scrollbar::new(ScrollbarOrientation::VerticalRight)
                    .begin_symbol(None)
                    .end_symbol(None),
                area,
                &mut sb,
            );
        }
    }

    fn render_value(&mut self, f: &mut Frame, area: Rect) {
        let inner_w = area.width.saturating_sub(2) as usize;
        let inner_h = area.height.saturating_sub(2) as usize;

        // Pre-wrap to the pane width ourselves so scrolling is by exact visual
        // rows (Paragraph's own Wrap makes scroll offsets guesswork), and so a
        // huge value only costs the rows we actually show.
        let logical = self.value_text();
        let wrapped: Vec<Line> = if inner_w == 0 {
            logical
        } else {
            logical.iter().flat_map(|l| wrap_line(l, inner_w)).collect()
        };
        let total = wrapped.len();
        let max_scroll = total.saturating_sub(inner_h);
        self.value_scroll = self.value_scroll.min(max_scroll as u16);
        let start = self.value_scroll as usize;
        let end = (start + inner_h).min(total);
        let slice: Vec<Line> = wrapped.get(start..end).map(|s| s.to_vec()).unwrap_or_default();

        let title = if max_scroll > 0 {
            let pct = start * 100 / max_scroll;
            format!(" value  [{pct}%] ")
        } else {
            " value ".to_string()
        };
        f.render_widget(
            Paragraph::new(slice).block(self.pane_block(title, Focus::Value)),
            area,
        );

        if total > inner_h {
            let mut sb = ScrollbarState::new(total).position(start);
            f.render_stateful_widget(
                Scrollbar::new(ScrollbarOrientation::VerticalRight)
                    .begin_symbol(None)
                    .end_symbol(None),
                area,
                &mut sb,
            );
        }
    }

    fn render_status(&self, f: &mut Frame, area: Rect) {
        let bottom = match &self.mode {
            Mode::Filter => format!("/{}", self.input),
            Mode::ConfirmDelete(k) => format!("delete {k}? (y/n)"),
            _ if self.view == View::Queues => {
                if self.drill.is_some() {
                    format!(
                        " {}  ·  [jobs] j/k · tab:value · x remove · R retry(failed) · r refresh · esc back · q quit",
                        self.status
                    )
                } else {
                    format!(
                        " {}  ·  [queues] j/k · f/a/w/c/d/i browse state · r refresh · Q keys · q quit",
                        self.status
                    )
                }
            }
            _ => {
                let f = if self.focus == Focus::Value { "value" } else { "tree" };
                let spin = if self.scanning {
                    format!("{} ", SPINNER[self.spinner_i % SPINNER.len()])
                } else {
                    String::new()
                };
                format!(
                    " {spin}{}  ·  [{f}] tab:focus · j/k · ⏎ toggle · Q queues · r refresh · / filter · d del · e edit · c conn · q quit",
                    self.status
                )
            }
        };
        f.render_widget(
            Paragraph::new(bottom).style(Style::default().fg(Color::Gray)),
            area,
        );
    }

    fn render_picker(&self, f: &mut Frame) {
        let area = centered(f.area(), 66, 55);
        f.render_widget(Clear, area);
        let split = Layout::default()
            .direction(Direction::Vertical)
            .constraints([Constraint::Min(1), Constraint::Length(3)])
            .split(area);
        let list_area = split[0];
        let footer_area = split[1];
        let items: Vec<ListItem> = self
            .conns
            .connections
            .iter()
            .enumerate()
            .map(|(i, c)| {
                let active = if self.conn_idx == Some(i) { "● " } else { "  " };
                ListItem::new(Line::from(vec![
                    Span::styled(active, Style::default().fg(Color::Green)),
                    Span::styled(format!("{:<14}", c.name), Style::default().add_modifier(Modifier::BOLD)),
                    Span::styled(c.redacted(), Style::default().fg(Color::DarkGray)),
                ]))
            })
            .collect();
        let list = List::new(items)
            .block(
                Block::default()
                    .borders(Borders::ALL)
                    .title(" connections  (⏎ connect · a add · e edit · d remove · esc) "),
            )
            .highlight_style(Style::default().bg(Color::Blue).add_modifier(Modifier::BOLD))
            .highlight_symbol("› ");
        let mut state = ListState::default();
        if !self.conns.connections.is_empty() {
            state.select(Some(self.picker_sel.min(self.conns.connections.len() - 1)));
        }
        f.render_stateful_widget(list, list_area, &mut state);

        // Footer: last connection error (red) + how to fix it.
        let footer = match &self.error {
            Some(err) => Paragraph::new(vec![
                Line::from(Span::styled(
                    format!("✗ {err}"),
                    Style::default().fg(Color::Red).add_modifier(Modifier::BOLD),
                )),
                Line::from(Span::styled(
                    "press e to edit this connection (add password / fix host), then ⏎ to retry",
                    Style::default().fg(Color::DarkGray),
                )),
            ]),
            None => Paragraph::new(Line::from(Span::styled(
                "⏎ connect · a add · e edit · d remove · esc close",
                Style::default().fg(Color::DarkGray),
            ))),
        };
        f.render_widget(footer.wrap(Wrap { trim: false }), footer_area);
    }

    fn render_form(&self, f: &mut Frame) {
        let area = centered(f.area(), 66, 85);
        f.render_widget(Clear, area);
        let title = if self.form.editing.is_some() { " edit connection " } else { " add connection " };

        let values = [
            self.form.name.clone(),
            self.form.url.clone(),
            self.form.host.clone(),
            self.form.port.clone(),
            self.form.db.clone(),
            self.form.username.clone(),
            self.form.password.clone(),
            self.form.password_env.clone(),
            if self.form.tls { "[x]".into() } else { "[ ]".into() },
        ];
        let mut body: Vec<Line> = FORM_LABELS
            .iter()
            .zip(values.iter())
            .enumerate()
            .map(|(i, (label, val))| {
                let active = self.form.field == i;
                let style = if active {
                    Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)
                } else {
                    Style::default()
                };
                Line::from(vec![
                    Span::styled(format!("{label:>13}  "), Style::default().fg(Color::DarkGray)),
                    Span::styled(val.clone(), style),
                    if active && i != TLS_FIELD { Span::styled("▏", style) } else { Span::raw("") },
                ])
            })
            .collect();
        body.push(Line::from(""));
        body.push(Line::from(Span::styled(
            "fill url OR host/port/db · space toggles tls",
            Style::default().fg(Color::DarkGray),
        )));
        body.push(Line::from(Span::styled(
            "tab/↑↓ move · ⏎ save · esc cancel · secrets → password_env",
            Style::default().fg(Color::DarkGray),
        )));

        let p = Paragraph::new(body)
            .block(Block::default().borders(Borders::ALL).title(title))
            .wrap(Wrap { trim: false });
        f.render_widget(p, area);
    }

    fn render_confirm_remove(&self, f: &mut Frame, idx: usize) {
        let area = centered(f.area(), 50, 18);
        f.render_widget(Clear, area);
        let name = self
            .conns
            .connections
            .get(idx)
            .map(|c| c.name.as_str())
            .unwrap_or("?");
        let p = Paragraph::new(format!("remove connection '{name}'? (y/n)"))
            .block(Block::default().borders(Borders::ALL).title(" confirm "));
        f.render_widget(p, area);
    }

    fn value_text(&self) -> Vec<Line<'static>> {
        let Some(v) = &self.value else {
            return vec![Line::from(Span::styled(
                "select a key",
                Style::default().fg(Color::DarkGray),
            ))];
        };
        let ttl = match v.ttl {
            -1 => "no expiry".to_string(),
            -2 => "missing".to_string(),
            n => format!("{}", fmt_duration(n)),
        };
        let key = self.current_key().unwrap_or_default();
        let (kind, size, mut body) = render_value(&v.value);

        let mut lines = vec![
            Line::from(Span::styled(
                key,
                Style::default().fg(Color::White).add_modifier(Modifier::BOLD),
            )),
            Line::from(vec![
                Span::styled(
                    format!(" {kind} "),
                    Style::default()
                        .bg(type_color(kind))
                        .fg(Color::Black)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::styled("  ", Style::default()),
                Span::styled(size, Style::default().fg(Color::Gray)),
                Span::styled("   ttl ", Style::default().fg(Color::DarkGray)),
                Span::styled(ttl, Style::default().fg(Color::Green)),
            ]),
            Line::from(""),
        ];
        // Cap absurdly large values so wrapping/rendering stays fast.
        const MAX_LINES: usize = 5000;
        if body.len() > MAX_LINES {
            let extra = body.len() - MAX_LINES;
            body.truncate(MAX_LINES);
            body.push(Line::from(Span::styled(
                format!("… {extra} more lines (value truncated)"),
                Style::default().fg(Color::DarkGray).add_modifier(Modifier::ITALIC),
            )));
        }
        lines.append(&mut body);
        lines
    }
}

/// Humanize a TTL in seconds (e.g. 3661 → "1h 1m 1s").
fn fmt_duration(secs: i64) -> String {
    if secs <= 0 {
        return format!("{secs}s");
    }
    let (h, m, s) = (secs / 3600, (secs % 3600) / 60, secs % 60);
    let mut out = String::new();
    if h > 0 {
        out.push_str(&format!("{h}h "));
    }
    if m > 0 {
        out.push_str(&format!("{m}m "));
    }
    out.push_str(&format!("{s}s"));
    out
}

/// Badge background color per Redis type.
fn type_color(kind: &str) -> Color {
    match kind {
        "string" => Color::Green,
        "hash" => Color::Blue,
        "list" => Color::Yellow,
        "set" => Color::Magenta,
        "zset" => Color::Cyan,
        "stream" => Color::LightMagenta,
        _ => Color::DarkGray,
    }
}

// JSON token colors.
const C_KEY: Color = Color::Cyan;
const C_STR: Color = Color::Green;
const C_NUM: Color = Color::Yellow;
const C_BOOL: Color = Color::Magenta;
const C_PUNCT: Color = Color::DarkGray;

/// Color a plain (unquoted) scalar hash value by inferred type.
fn plain_value_span(v: &str) -> Span<'static> {
    if v == "true" || v == "false" {
        Span::styled(v.to_string(), Style::default().fg(C_BOOL))
    } else if !v.is_empty() && v.parse::<f64>().is_ok() {
        Span::styled(v.to_string(), Style::default().fg(C_NUM))
    } else {
        Span::styled(v.to_string(), Style::default().fg(Color::White))
    }
}

/// If `s` is a JSON object/array, pretty-print it into syntax-highlighted lines
/// (indented by `pad`). String values containing escaped `\n` are split onto
/// real lines so stacktraces read naturally. None when not worth expanding.
fn json_lines(s: &str, pad: &str) -> Option<Vec<Line<'static>>> {
    let parsed: serde_json::Value = serde_json::from_str(s.trim()).ok()?;
    if !(parsed.is_object() || parsed.is_array()) {
        return None;
    }
    let pretty = serde_json::to_string_pretty(&parsed).ok()?;
    let mut out = Vec::new();
    for line in pretty.lines() {
        out.extend(color_json_line(line, pad));
    }
    Some(out)
}

/// Index of the closing quote of a JSON string starting at byte 0.
fn end_quote(s: &str) -> Option<usize> {
    let b = s.as_bytes();
    let mut i = 1;
    while i < b.len() {
        match b[i] {
            b'\\' => i += 2,
            b'"' => return Some(i),
            _ => i += 1,
        }
    }
    None
}

/// Emit the styled span(s) for a JSON value token onto `spans`, returning any
/// extra continuation lines (for multi-line strings).
fn emit_value(val: &str, trailing: &str, mut spans: Vec<Span<'static>>, indent: &str) -> Vec<Line<'static>> {
    let dim = Style::default().fg(C_PUNCT);
    if val == "{" || val == "[" {
        spans.push(Span::styled(format!("{val}{trailing}"), dim));
        return vec![Line::from(spans)];
    }
    if val.starts_with('"') {
        let s = Style::default().fg(C_STR);
        // Split escaped newlines onto real lines (stacktraces, etc.).
        if val.contains("\\n") {
            let parts: Vec<&str> = val.split("\\n").collect();
            let mut lines = Vec::new();
            spans.push(Span::styled(parts[0].to_string(), s));
            lines.push(Line::from(spans));
            let cont = format!("{indent}    ");
            for (i, p) in parts.iter().enumerate().skip(1) {
                let text = if i == parts.len() - 1 { format!("{p}{trailing}") } else { p.to_string() };
                lines.push(Line::from(vec![Span::raw(cont.clone()), Span::styled(text, s)]));
            }
            return lines;
        }
        spans.push(Span::styled(format!("{val}{trailing}"), s));
        return vec![Line::from(spans)];
    }
    let color = match val {
        "true" | "false" => C_BOOL,
        "null" => C_PUNCT,
        _ => C_NUM,
    };
    spans.push(Span::styled(format!("{val}{trailing}"), Style::default().fg(color)));
    vec![Line::from(spans)]
}

/// Word-wrap a styled line to `width` columns, preserving each span's style.
/// Breaks at spaces where possible, hard-breaks over-long tokens.
fn wrap_line(line: &Line<'static>, width: usize) -> Vec<Line<'static>> {
    if width == 0 {
        return vec![line.clone()];
    }
    // Flatten to (char, style) cells.
    let mut cells: Vec<(char, Style)> = Vec::new();
    for span in &line.spans {
        for ch in span.content.chars() {
            cells.push((ch, span.style));
        }
    }
    if cells.is_empty() {
        return vec![Line::from("")];
    }

    let mut rows: Vec<Vec<(char, Style)>> = Vec::new();
    let mut cur: Vec<(char, Style)> = Vec::new();
    let mut last_space: Option<usize> = None;
    for (ch, st) in cells {
        cur.push((ch, st));
        if ch == ' ' {
            last_space = Some(cur.len() - 1);
        }
        if cur.len() > width {
            match last_space {
                Some(sp) if sp > 0 => {
                    let tail = cur.split_off(sp + 1);
                    rows.push(std::mem::take(&mut cur));
                    cur = tail;
                }
                _ => {
                    // No usable break point — hard wrap.
                    let last = cur.pop().unwrap();
                    rows.push(std::mem::take(&mut cur));
                    cur.push(last);
                }
            }
            last_space = None;
        }
    }
    if !cur.is_empty() || rows.is_empty() {
        rows.push(cur);
    }

    rows.into_iter()
        .map(|row| {
            let mut spans = Vec::new();
            let mut buf = String::new();
            let mut cur_style: Option<Style> = None;
            for (ch, st) in row {
                if Some(st) != cur_style {
                    if let Some(s) = cur_style {
                        spans.push(Span::styled(std::mem::take(&mut buf), s));
                    }
                    cur_style = Some(st);
                }
                buf.push(ch);
            }
            if let Some(s) = cur_style {
                spans.push(Span::styled(buf, s));
            }
            if spans.is_empty() {
                Line::from("")
            } else {
                Line::from(spans)
            }
        })
        .collect()
}

/// Syntax-color one line of pretty-printed JSON.
fn color_json_line(line: &str, pad: &str) -> Vec<Line<'static>> {
    let dim = Style::default().fg(C_PUNCT);
    let indent_len = line.len() - line.trim_start().len();
    let indent = format!("{pad}{}", &line[..indent_len]);
    let mut content = line.trim_start().to_string();
    let mut trailing = String::new();
    if content.ends_with(',') {
        content.pop();
        trailing = ",".into();
    }

    if matches!(content.as_str(), "{" | "}" | "[" | "]") {
        return vec![Line::from(vec![
            Span::raw(indent),
            Span::styled(format!("{content}{trailing}"), dim),
        ])];
    }

    // "key": value
    if content.starts_with('"') {
        if let Some(eq) = end_quote(&content) {
            let after = &content[eq + 1..];
            if let Some(rest) = after.strip_prefix(':') {
                let key = content[..=eq].to_string();
                let val = rest.trim_start().to_string();
                let spans = vec![
                    Span::raw(indent.clone()),
                    Span::styled(key, Style::default().fg(C_KEY)),
                    Span::styled(": ", dim),
                ];
                return emit_value(&val, &trailing, spans, &indent);
            }
        }
    }

    // bare scalar (array element)
    emit_value(&content, &trailing, vec![Span::raw(indent.clone())], &indent)
}

/// A centered rectangle, `pw`% wide and `ph`% tall of `area`.
fn centered(area: Rect, pw: u16, ph: u16) -> Rect {
    let v = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Percentage((100 - ph) / 2),
            Constraint::Percentage(ph),
            Constraint::Percentage((100 - ph) / 2),
        ])
        .split(area);
    Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage((100 - pw) / 2),
            Constraint::Percentage(pw),
            Constraint::Percentage((100 - pw) / 2),
        ])
        .split(v[1])[1]
}

fn render_value(v: &RedisValue) -> (&'static str, String, Vec<Line<'static>>) {
    match v {
        RedisValue::String { value } => {
            let size = format!("{} chars", value.len());
            // Pretty-print JSON strings; otherwise show raw (Wrap handles length).
            let body = match json_lines(value, "") {
                Some(lines) => lines,
                None => value.lines().map(|l| Line::from(l.to_string())).collect(),
            };
            ("string", size, body)
        }
        RedisValue::Hash { value } => {
            let field = Style::default().fg(Color::LightBlue).add_modifier(Modifier::BOLD);
            let mut body = Vec::new();
            for (k, val) in value {
                match json_lines(val, "  ") {
                    Some(mut json) => {
                        body.push(Line::from(Span::styled(format!("{k}:"), field)));
                        body.append(&mut json);
                    }
                    None => body.push(Line::from(vec![
                        Span::styled(format!("{k}: "), field),
                        plain_value_span(val),
                    ])),
                }
            }
            ("hash", format!("{} fields", value.len()), body)
        }
        RedisValue::List { value } => {
            let body = value
                .iter()
                .enumerate()
                .map(|(i, x)| {
                    Line::from(vec![
                        Span::styled(format!("{i:>4}  "), Style::default().fg(Color::DarkGray)),
                        Span::raw(x.clone()),
                    ])
                })
                .collect();
            ("list", format!("{} items", value.len()), body)
        }
        RedisValue::Set { value } => {
            let body = value.iter().map(|x| Line::from(format!("• {x}"))).collect();
            ("set", format!("{} members", value.len()), body)
        }
        RedisValue::Zset { value } => {
            let body = value
                .iter()
                .enumerate()
                .map(|(i, m)| {
                    Line::from(vec![
                        Span::styled(format!("{i:>4}  "), Style::default().fg(Color::DarkGray)),
                        Span::raw(m.member.clone()),
                        Span::styled(format!("  ({})", m.score), Style::default().fg(Color::DarkGray)),
                    ])
                })
                .collect();
            ("zset", format!("{} members", value.len()), body)
        }
        RedisValue::Stream { value } => {
            let body = value.iter().map(|x| Line::from(x.clone())).collect();
            ("stream", format!("{} entries", value.len()), body)
        }
        RedisValue::None => ("none", "0".into(), vec![Line::from("(key does not exist)")]),
    }
}

/// Write `current` to a temp file, open $EDITOR on it, read it back.
/// Returns None if the content is unchanged.
fn edit_in_editor(current: &str) -> Result<Option<String>> {
    let editor = std::env::var("VISUAL")
        .or_else(|_| std::env::var("EDITOR"))
        .unwrap_or_else(|_| "vi".into());
    let mut path = std::env::temp_dir();
    path.push(format!("redis-zed-edit-{}.txt", std::process::id()));
    {
        let mut fh = std::fs::File::create(&path)?;
        fh.write_all(current.as_bytes())?;
    }
    let mut parts = editor.split_whitespace();
    let prog = parts.next().ok_or_else(|| anyhow!("empty $EDITOR"))?;
    let status = std::process::Command::new(prog).args(parts).arg(&path).status()?;
    if !status.success() {
        let _ = std::fs::remove_file(&path);
        return Err(anyhow!("editor exited with {status}"));
    }
    let new = std::fs::read_to_string(&path)?;
    let _ = std::fs::remove_file(&path);
    if new.trim_end_matches('\n') == current {
        Ok(None)
    } else {
        Ok(Some(new.trim_end_matches('\n').to_string()))
    }
}
