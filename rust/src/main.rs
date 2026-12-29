//! ytcast: cast from the YouTube Music app to the players of Music Assistant.
//! Every enabled player shows up in the phone's cast list.

mod deck;
mod dial;
mod lounge;
mod ma;
mod player;
mod queue;
mod ssdp;
mod target;

use std::collections::{BTreeMap, HashMap};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{broadcast, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use ma::{Event, Ma};
use ssdp::Device;
use target::{Common, Target};

/// Players that drop off the network for a moment stay in the list.
const GONE_AFTER: Duration = Duration::from_secs(120);
const LOOK_AGAIN: Duration = Duration::from_secs(60);

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// This machine's address in the house, e.g. 192.168.1.10
    #[arg(long, env = "YTCAST_IP")]
    ip: Ipv4Addr,
    /// First port; every player gets its own and keeps it
    #[arg(long, env = "YTCAST_PORT", default_value_t = 8840)]
    port: u16,
    /// Where screens and ports are kept
    #[arg(long, env = "YTCAST_STATE")]
    state_dir: PathBuf,
    #[arg(long, env = "MA_SERVER_URL", default_value = "http://127.0.0.1:8095")]
    ma_url: String,
    /// Long-lived token of a Music Assistant user
    #[arg(long, env = "MA_TOKEN", hide_env_values = true, required_unless_present = "stdio")]
    ma_token: Option<String>,
    /// Talk to Music Assistant over stdin and stdout, and stop when stdin closes: for its plugin
    #[arg(long)]
    stdio: bool,
    /// Only these players (names, comma separated); empty for all
    #[arg(long, env = "YTCAST_ONLY", value_delimiter = ',')]
    only: Vec<String>,
    /// Not these players (names, comma separated)
    #[arg(long, env = "YTCAST_EXCLUDE", value_delimiter = ',')]
    exclude: Vec<String>,
    /// The phone can not set the volume above this
    #[arg(long, env = "YTCAST_MAX_VOLUME", default_value_t = 60, value_parser = clap::value_parser!(u8).range(1..=100))]
    max_volume: u8,
    /// Other maximum for some players: name=70, comma separated
    #[arg(long, env = "YTCAST_MAX_VOLUMES", value_delimiter = ',', value_parser = name_and_volume)]
    max_volumes: Vec<(String, u8)>,
    /// Record all lounge messages in <state-dir>/messages.jsonl (contains account names)
    #[arg(long)]
    record: bool,
}

fn name_and_volume(s: &str) -> Result<(String, u8), String> {
    let (name, volume) = s.rsplit_once('=').ok_or("expected name=volume")?;
    let volume = volume.trim().parse().ok().filter(|v| (1..=100).contains(v)).ok_or("volume must be 1 to 100")?;
    Ok((name.trim().to_string(), volume))
}

fn same(a: &str, b: &str) -> bool {
    a.trim().to_lowercase() == b.trim().to_lowercase()
}

impl Args {
    /// (id, name) of a player that belongs in the cast list.
    fn wanted(&self, p: &Value) -> Option<(String, String)> {
        let yes = |key: &str| p[key] == true;
        if !yes("available") || p["enabled"] == false || yes("hide_in_ui") || yes("private") || yes("needs_setup") {
            return None;
        }
        let (id, name) = (p["player_id"].as_str()?, p["name"].as_str()?);
        let listed = |list: &[String]| list.iter().any(|n| same(n, name));
        let only: Vec<String> = self.only.iter().filter(|n| !n.trim().is_empty()).cloned().collect();
        ((only.is_empty() || listed(&only)) && !listed(&self.exclude)).then(|| (id.into(), name.into()))
    }

    fn max_volume(&self, name: &str) -> u8 {
        self.max_volumes.iter().find(|(n, _)| same(n, name)).map_or(self.max_volume, |(_, v)| *v)
    }
}

struct Shown {
    target: Arc<Target>,
    device: Device,
    server: JoinHandle<()>,
    seen: Instant,
}

/// Keeps the cast list equal to Music Assistant's players.
struct Players {
    args: Args,
    common: Common,
    /// player id -> port; phones remember the address
    ports: BTreeMap<String, u16>,
    shown: HashMap<String, Shown>,
    devices: watch::Sender<Vec<Device>>,
}

impl Players {
    async fn run(mut self) {
        let mut events = self.common.ma.events();
        loop {
            self.refresh().await;
            let again = tokio::time::sleep(LOOK_AGAIN);
            tokio::pin!(again);
            loop {
                tokio::select! {
                    _ = &mut again => break,
                    e = events.recv() => match e {
                        Ok(Event::Connected | Event::Players) => {
                            // they come in bunches
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            events = events.resubscribe();
                            break;
                        }
                        Err(broadcast::error::RecvError::Closed) => return,
                        _ => {}
                    },
                }
            }
        }
    }

    async fn refresh(&mut self) {
        let players = match self.common.ma.call("players/all", json!({})).await {
            Ok(p) => p,
            Err(e) => {
                tracing::debug!("players: {e}");
                return; // the list stays as it was
            }
        };
        let wanted: HashMap<String, String> =
            players.as_array().into_iter().flatten().filter_map(|p| self.args.wanted(p)).collect();
        let listed = |id: &str| players.as_array().into_iter().flatten().find(|p| p["player_id"] == id);
        let mut drop_now = Vec::new();
        for (id, shown) in &mut self.shown {
            // out of reach may be a hiccup; no longer listed or wanted is a choice
            let away = listed(id).is_some_and(|p| p["available"] != true);
            match wanted.get(id) {
                Some(name) if *name == shown.target.name => shown.seen = Instant::now(),
                Some(_) if shown.target.running().await => {} // renamed: after this session
                Some(_) => drop_now.push(id.clone()),
                None if away && (shown.seen.elapsed() < GONE_AFTER || shown.target.running().await) => {}
                None => drop_now.push(id.clone()),
            }
        }
        for id in drop_now {
            if let Some(shown) = self.shown.remove(&id) {
                tracing::info!("{} leaves the cast list", shown.target.name);
                shown.target.close().await;
                shown.server.abort();
                let _ = shown.server.await; // frees the port
            }
        }
        for (id, name) in wanted {
            if !self.shown.contains_key(&id) {
                match self.show(&id, name.clone()).await {
                    Ok(shown) => drop(self.shown.insert(id, shown)),
                    Err(e) => tracing::error!("{name}: {e:#}"),
                }
            }
        }
        let mut now: Vec<Device> = self.shown.values().map(|s| s.device.clone()).collect();
        now.sort_by(|a, b| a.location.cmp(&b.location));
        self.devices.send_if_modified(|d| std::mem::replace(d, now.clone()) != now);
    }

    async fn show(&mut self, id: &str, name: String) -> Result<Shown> {
        let port = self.port(id)?;
        let addr = SocketAddrV4::new(self.args.ip, port);
        let listener = TcpListener::bind(addr).await.with_context(|| format!("listen on {addr}"))?;
        let max = self.args.max_volume(&name);
        tracing::info!("{name} is in the cast list ({addr}, volume up to {max})");
        let target = Arc::new(Target::new(id.into(), name, max, &self.common));
        let device = Device { uuid: target.uuid.clone(), location: dial::location(addr) };
        let router = dial::router(addr, target.clone());
        let server = tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, router).await {
                tracing::error!("{addr}: {e}");
            }
        });
        Ok(Shown { target, device, server, seen: Instant::now() })
    }

    fn port(&mut self, id: &str) -> Result<u16> {
        if let Some(p) = self.ports.get(id) {
            return Ok(*p);
        }
        let port =
            (self.args.port..=u16::MAX).find(|p| !self.ports.values().any(|q| q == p)).context("no free port")?;
        self.ports.insert(id.into(), port);
        lounge::write_private(&self.common.dir.join("ports.json"), &serde_json::to_vec_pretty(&self.ports)?)?;
        Ok(port)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let log = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_writer(std::io::stderr);
    // the plugin puts these lines in Music Assistant's log, which adds the time
    if args.stdio {
        log.with_ansi(false).with_target(false).without_time().init()
    } else {
        log.init()
    }
    let dir = args.state_dir.clone();
    std::fs::create_dir_all(&dir).with_context(|| format!("create {}", dir.display()))?;
    let ports = match std::fs::read(dir.join("ports.json")) {
        Ok(b) => serde_json::from_slice(&b).context("ports.json is damaged; remove it to start over")?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
        Err(e) => return Err(e).context("ports.json"),
    };
    let http = reqwest::Client::builder().user_agent("Mozilla/5.0 (SMART-TV; Linux) ytcast/0.1").build()?;
    let (ma, mut gone) = if args.stdio {
        Ma::stdio()
    } else {
        let token = args.ma_token.as_deref().unwrap_or_default().trim().to_string();
        (Ma::start(ma::ws_url(&args.ma_url), token), tokio::spawn(std::future::pending()))
    };
    let stop = Arc::new(watch::Sender::new(false));
    let (devices, devices_rx) = watch::channel(Vec::new());
    let mut ssdp = ssdp::Ssdp::new(args.ip, devices_rx)?;
    let common = Common { ma, http, dir, record: args.record, stop: stop.clone() };
    let mut players = tokio::spawn(Players { args, common, ports, shown: HashMap::new(), devices }.run());

    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = ssdp.run() => {}
        r = &mut players => r.context("players")?,
        _ = &mut gone => {}
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    tracing::info!("stopping");
    ssdp.byebye().await;
    // sessions say goodbye to YouTube; they listen until they are done
    stop.send_replace(true);
    players.abort();
    let _ = tokio::time::timeout(Duration::from_secs(3), stop.closed()).await;
    // not by returning: that would wait for the thread that reads stdin
    std::process::exit(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn which_players() {
        let args = |more: &[&str]| {
            let base = ["ytcast", "--ip", "10.0.0.2", "--state-dir", "x", "--ma-token", "t"];
            Args::try_parse_from(base.iter().chain(more)).unwrap()
        };
        let p = |extra: Value| {
            let mut p = json!({"player_id": "p1", "name": "Kitchen", "available": true, "enabled": true});
            p.as_object_mut().unwrap().extend(extra.as_object().unwrap().clone());
            p
        };
        let all = args(&[]);
        assert_eq!(all.wanted(&p(json!({}))), Some(("p1".into(), "Kitchen".into())));
        for no in [
            json!({"available": false}),
            json!({"enabled": false}),
            json!({"hide_in_ui": true}),
            json!({"private": true}),
        ] {
            assert_eq!(all.wanted(&p(no)), None);
        }
        assert!(args(&["--only", "garage, kitchen"]).wanted(&p(json!({}))).is_some());
        assert!(args(&["--only", "garage"]).wanted(&p(json!({}))).is_none());
        assert!(args(&["--only", ""]).wanted(&p(json!({}))).is_some());
        assert!(args(&["--exclude", "KITCHEN"]).wanted(&p(json!({}))).is_none());
        let v = args(&["--max-volume", "50", "--max-volumes", "Kitchen=70,Garden=20"]);
        assert_eq!((v.max_volume("kitchen"), v.max_volume("Attic")), (70, 50));
    }
}
