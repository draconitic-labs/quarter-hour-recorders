mod collector;
mod config;
mod decode;
mod kalshi;
mod live;
mod recorder;

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;

use serde_json::json;
use wisp::prelude::*;
use wisp_webview::{same_origin, scheme, Event, Invoke, Webview, WebviewOptions};

use crate::collector::CollectorContext;
use crate::config::AppConfig;
use crate::kalshi::KalshiSigner;
use crate::live::{LiveSnapshot, LiveState, SharedLiveState};
use crate::recorder::RecorderRuntime;

struct AppState {
    project_root: PathBuf,
    config: AppConfig,
    live: SharedLiveState,
    signer: Arc<KalshiSigner>,
    controller: Mutex<Controller>,
}

#[derive(Default)]
struct Controller {
    session_id: Option<String>,
    recorder: Option<Arc<RecorderRuntime>>,
    groups: Vec<GroupRuntime>,
}

struct GroupRuntime {
    id: String,
    stop: Arc<AtomicBool>,
    workers: Vec<JoinHandle<()>>,
}

impl AppState {
    fn load() -> Result<Self, String> {
        let project_root = project_root();
        let config = AppConfig::load(&project_root).map_err(|error| error.to_string())?;
        let credentials = crate::config::KalshiCredentials::load(&project_root)?;
        let signer = KalshiSigner::new(&credentials)?;
        let live = Arc::new(Mutex::new(LiveState::new(&config)));
        Ok(Self {
            project_root,
            config,
            live,
            signer: Arc::new(signer),
            controller: Mutex::new(Controller::default()),
        })
    }
}

fn project_root() -> PathBuf {
    // The folder that holds config/ and ui/: above the binary, or the current one.
    if let Ok(exe) = std::env::current_exe() {
        for ancestor in exe.ancestors().skip(1) {
            if ancestor.join("config").join("streams.json").is_file()
                && ancestor.join("ui").join("index.html").is_file()
            {
                return ancestor.to_path_buf();
            }
        }
    }
    std::env::current_dir().unwrap_or_default()
}

fn snapshot_inner(state: &AppState) -> Result<LiveSnapshot, String> {
    state
        .live
        .lock()
        .map(|live| live.snapshot())
        .map_err(|_| "live-state lock poisoned".to_owned())
}

fn start_session(state: &AppState) -> Result<LiveSnapshot, String> {
    let mut controller = state
        .controller
        .lock()
        .map_err(|_| "controller lock poisoned".to_owned())?;
    if controller.session_id.is_some() {
        return Err("capture is already running".to_owned());
    }
    let session_id = format!("session-{}", chrono::Local::now().format("%Y%m%d-%H%M%S"));
    let recorder = RecorderRuntime::start(&state.project_root, &session_id)
        .map_err(|error| format!("recorder start failed: {error}"))?;
    let recorder = Arc::new(recorder);
    let session_path = recorder.session_dir().to_string_lossy().to_string();
    recorder
        .write_start_manifest(&json!({
            "format": "quarter-hour-recorder-session",
            "schema_version": 1,
            "application_version": env!("CARGO_PKG_VERSION"),
            "session_id": session_id,
            "started_utc": chrono::Utc::now().to_rfc3339(),
            "capture_semantics": {
                "inbound_payload": "verbatim JSON token bytes; outer transport whitespace removed",
                "receipt_clock": "host unix ns",
                "persistence_policy": "lossless blocking JSONL per source",
                "display_policy": "display-only decode; raw frames never altered",
                "trading_capability": "absent",
                "secrets_policy": "read from project secrets only; never recorded"
            },
            "rest_poll_ms": state.config.rest_poll_ms,
            "groups": state.config.groups.iter().map(|group| json!({
                "id": group.id,
                "label": group.label,
                "kalshi_series": group.kalshi_series,
                "kalshi_underlying": group.kalshi_underlying
            })).collect::<Vec<_>>()
        }))
        .map_err(|error| format!("start manifest failed: {error}"))?;
    {
        let mut live = state
            .live
            .lock()
            .map_err(|_| "live lock poisoned".to_owned())?;
        live.session_started(session_id.clone(), session_path);
    }
    controller.session_id = Some(session_id);
    controller.recorder = Some(Arc::clone(&recorder));
    let enabled_groups: Vec<_> = {
        let live = state
            .live
            .lock()
            .map_err(|_| "live lock poisoned".to_owned())?;
        state
            .config
            .groups
            .iter()
            .filter(|group| live.group_enabled(&group.id))
            .cloned()
            .collect()
    };
    for group in enabled_groups {
        start_group_locked(state, &mut controller, &group)?;
    }
    snapshot_inner(state)
}

fn stop_session(state: &AppState) -> Result<LiveSnapshot, String> {
    let mut controller = state
        .controller
        .lock()
        .map_err(|_| "controller lock poisoned".to_owned())?;
    if controller.session_id.is_none() {
        return Err("capture is not running".to_owned());
    }
    let mut groups = std::mem::take(&mut controller.groups);
    for group in &mut groups {
        group.stop.store(true, Ordering::Relaxed);
    }
    for mut group in groups {
        for worker in group.workers.drain(..) {
            let _ = worker.join();
        }
    }
    let summary = {
        let live = state
            .live
            .lock()
            .map_err(|_| "live lock poisoned".to_owned())?;
        let snapshot = live.snapshot();
        json!({
            "stopped_utc": chrono::Utc::now().to_rfc3339(),
            "session_id": snapshot.session_id,
            "total_frames": snapshot.total_frames,
            "total_bytes": snapshot.total_bytes
        })
    };
    if let Some(recorder) = controller.recorder.take() {
        if let Some(recorder) = Arc::into_inner(recorder) {
            recorder.finish(&summary);
        }
    }
    {
        let mut live = state
            .live
            .lock()
            .map_err(|_| "live lock poisoned".to_owned())?;
        live.session_stopped();
    }
    controller.session_id = None;
    snapshot_inner(state)
}

fn start_group_session(state: &AppState, group_id: &str) -> Result<LiveSnapshot, String> {
    let mut controller = state
        .controller
        .lock()
        .map_err(|_| "controller lock poisoned".to_owned())?;
    if controller.session_id.is_none() {
        return Err("start the capture first".to_owned());
    }
    if controller.groups.iter().any(|group| group.id == group_id) {
        return Err(format!("group {group_id} is already running"));
    }
    let group = state
        .config
        .groups
        .iter()
        .find(|group| group.id == group_id)
        .cloned()
        .ok_or_else(|| format!("unknown group {group_id}"))?;
    {
        let mut live = state
            .live
            .lock()
            .map_err(|_| "live lock poisoned".to_owned())?;
        live.set_group_enabled(group_id, true);
    }
    start_group_locked(state, &mut controller, &group)?;
    snapshot_inner(state)
}

fn start_group_locked(
    state: &AppState,
    controller: &mut Controller,
    group: &crate::config::GroupConfig,
) -> Result<(), String> {
    let recorder = controller
        .recorder
        .as_ref()
        .ok_or_else(|| "no active recorder".to_owned())?;
    let stop = Arc::new(AtomicBool::new(false));
    let context = CollectorContext {
        project_root: state.project_root.clone(),
        group: group.clone(),
        stop: Arc::clone(&stop),
        recorder: Arc::clone(recorder),
        live: Arc::clone(&state.live),
        signer: Arc::clone(&state.signer),
        config: state.config.clone(),
    };
    {
        let mut live = state
            .live
            .lock()
            .map_err(|_| "live lock poisoned".to_owned())?;
        live.set_group_running(&group.id, true, "starting collectors");
    }
    let workers = collector::spawn_group(&context);
    controller.groups.push(GroupRuntime {
        id: group.id.clone(),
        stop,
        workers,
    });
    Ok(())
}

fn stop_group_session(state: &AppState, group_id: &str) -> Result<LiveSnapshot, String> {
    let mut controller = state
        .controller
        .lock()
        .map_err(|_| "controller lock poisoned".to_owned())?;
    let position = controller
        .groups
        .iter()
        .position(|group| group.id == group_id)
        .ok_or_else(|| format!("group {group_id} is not running"))?;
    let mut group = controller.groups.remove(position);
    group.stop.store(true, Ordering::Relaxed);
    for worker in group.workers.drain(..) {
        let _ = worker.join();
    }
    {
        let mut live = state
            .live
            .lock()
            .map_err(|_| "live lock poisoned".to_owned())?;
        live.set_group_enabled(group_id, false);
        live.set_group_running(group_id, false, "stopped from UI");
        live.remove_group_sources(group_id);
    }
    snapshot_inner(state)
}

fn main() {
    let arguments: Vec<String> = std::env::args().collect();
    let capture_seconds = arguments
        .windows(2)
        .find(|pair| pair[0] == "--capture-seconds")
        .and_then(|pair| pair[1].parse::<u64>().ok())
        .filter(|seconds| *seconds > 0);
    let state = AppState::load().unwrap_or_else(|error| {
        eprintln!("failed to initialize quarter-hour-recorder: {error}");
        std::process::exit(1);
    });
    // Opening the window records nothing until START, unless one of these is given.
    if capture_seconds.is_some() || arguments.iter().any(|argument| argument == "--autostart") {
        if let Err(error) = start_session(&state) {
            eprintln!("autostart failed: {error}");
        }
    }
    if let Some(seconds) = capture_seconds {
        std::thread::sleep(std::time::Duration::from_secs(seconds));
        if let Err(error) = stop_session(&state) {
            eprintln!("timed capture stop failed: {error}");
            std::process::exit(1);
        }
        return;
    }
    if let Err(error) = wisp::run_until_quit(Recorder {
        state: Arc::new(state),
        web: None,
        closing: false,
    }) {
        eprintln!("quarter-hour-recorder window: {error}");
        std::process::exit(1);
    }
}

/// The interface, built in by build.rs.
const UI: scheme::Files = include!(concat!(env!("OUT_DIR"), "/ui_files.rs"));
const CSP: &str = "default-src 'self'; connect-src 'none'; img-src 'self' data:; style-src 'self'; font-src 'self'; script-src 'self'; object-src 'none'; base-uri 'none'; frame-src 'none'; form-action 'none'";
/// The program name, which the launcher's `StartupWMClass` matches, and the page's scheme.
const APP_ID: &str = "quarter-hour-recorder";

/// A recorder command from the page, answered with the snapshot as JSON.
fn call(state: &AppState, command: &str, args: &str) -> Result<String, String> {
    let group = || {
        serde_json::from_str::<serde_json::Value>(args)
            .ok()
            .and_then(|args| args.get("groupId")?.as_str().map(str::to_owned))
            .ok_or_else(|| "groupId is missing".to_owned())
    };
    let snapshot = match command {
        "snapshot" => snapshot_inner(state),
        "start_capture" => start_session(state),
        "stop_capture" => stop_session(state),
        "start_group" => start_group_session(state, &group()?),
        "stop_group" => stop_group_session(state, &group()?),
        other => Err(format!("unknown command {other}")),
    }?;
    serde_json::to_string(&snapshot).map_err(|error| error.to_string())
}

#[derive(Clone)]
enum Msg {
    Web(Event),
    Answered(u64, Result<String, String>),
    Stopped,
}

struct Recorder {
    state: Arc<AppState>,
    web: Option<Webview>,
    closing: bool,
}

impl App for Recorder {
    type Message = Msg;

    fn init(&mut self, cx: &mut Ctx<Msg>) {
        let options = WebviewOptions::new(
            "Quarter Hour Recorder",
            scheme::url(APP_ID, "/"),
        )
        .size(1520.0, 960.0)
        .min_size(1180.0, 760.0)
        .decorations(false)
        .background([0x00, 0x00, 0x00, 0xff])
        .app_id(APP_ID)
        .incognito(true)
        .scheme(APP_ID, scheme::serve(UI, Some(CSP)));
        let origin = scheme::origin(APP_ID);
        let allow = move |url: &str| same_origin(url, &origin);
        match Webview::open(options, allow, cx.proxy(), Msg::Web) {
            Ok(web) => self.web = Some(web),
            Err(error) => {
                eprintln!("quarter-hour-recorder window: {error}");
                cx.quit();
            }
        }
    }

    /// The webview is the only window.
    fn view(&self, _window: WindowId) -> Element<Msg> {
        text("").into()
    }

    fn update(&mut self, msg: Msg, cx: &mut Ctx<Msg>) {
        let Some(web) = &mut self.web else { return };
        match msg {
            // The page's own title bar: these act on the window, at once.
            Msg::Web(Event::Invoke(Invoke { id, command, .. }))
                if command.starts_with("window_") =>
            {
                match command.as_str() {
                    "window_drag" => web.start_drag(),
                    "window_minimize" => web.minimize(),
                    "window_toggle_maximize" => web.set_maximized(!web.is_maximized()),
                    "window_toggle_fullscreen" => web.set_fullscreen(!web.is_fullscreen()),
                    "window_close" => web.request_close(),
                    _ => {}
                }
                web.resolve(id, "null");
            }
            Msg::Web(Event::Invoke(Invoke {
                id, command, args, ..
            })) => {
                let state = self.state.clone();
                cx.spawn(move || Msg::Answered(id, call(&state, &command, &args)));
            }
            // Closing the window while live performs the same stop-and-flush path, off the UI thread.
            Msg::Web(Event::CloseRequested) if !self.closing => {
                self.closing = true;
                let state = self.state.clone();
                cx.spawn(move || {
                    let _ = stop_session(&state);
                    Msg::Stopped
                });
            }
            Msg::Stopped => web.close(),
            Msg::Web(Event::Closed) => cx.quit(),
            Msg::Web(Event::Failed(why)) => {
                eprintln!("quarter-hour-recorder: the web engine: {why}")
            }
            Msg::Web(_) => {}
            Msg::Answered(id, Ok(json)) => web.resolve(id, &json),
            Msg::Answered(id, Err(message)) => {
                web.reject(id, &serde_json::Value::String(message).to_string())
            }
        }
    }
}
