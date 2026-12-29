//! SSDP: makes the players show up in the phone's cast list. One socket serves all players.

use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use anyhow::{Context, Result};
use socket2::{Domain, Protocol, Socket, Type};
use tokio::net::UdpSocket;
use tokio::sync::watch;

const GROUP: Ipv4Addr = Ipv4Addr::new(239, 255, 255, 250);
const PORT: u16 = 1900;
const MAX_AGE: u32 = 1800;
const REPEAT: Duration = Duration::from_secs(600);
const SERVER: &str = "Linux/6 UPnP/1.1 ytcast/0.1";
const DIAL_SERVICE: &str = "urn:dial-multiscreen-org:service:dial:1";
const DIAL_DEVICE: &str = "urn:dial-multiscreen-org:device:dial:1";

#[derive(Clone, Debug, PartialEq)]
pub struct Device {
    pub uuid: String,
    pub location: String,
}

impl Device {
    /// (type, unique name) of everything this device is
    fn kinds(&self) -> [(String, String); 4] {
        let id = format!("uuid:{}", self.uuid);
        let named = |t: &str| (t.to_string(), format!("{id}::{t}"));
        [named(DIAL_SERVICE), named(DIAL_DEVICE), named("upnp:rootdevice"), (id.clone(), id.clone())]
    }
}

pub struct Ssdp {
    listen: UdpSocket,
    talk: UdpSocket,
    devices: watch::Receiver<Vec<Device>>,
}

impl Ssdp {
    pub fn new(ip: Ipv4Addr, devices: watch::Receiver<Vec<Device>>) -> Result<Ssdp> {
        // Port 1900 is shared with other programs (Home Assistant, Music Assistant).
        let s = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        s.set_reuse_address(true)?;
        #[cfg(target_os = "macos")]
        s.set_reuse_port(true)?;
        s.set_nonblocking(true)?;
        s.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, PORT)).into()).context("UDP port 1900")?;
        s.join_multicast_v4(&GROUP, &ip).context("join the SSDP group")?;

        let t = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        t.set_nonblocking(true)?;
        t.set_multicast_if_v4(&ip)?;
        t.set_multicast_ttl_v4(4)?;
        t.bind(&SocketAddr::from((ip, 0)).into())?;
        Ok(Ssdp { listen: UdpSocket::from_std(s.into())?, talk: UdpSocket::from_std(t.into())?, devices })
    }

    /// Announce, repeat that now and then, and answer searches. Runs until dropped.
    pub async fn run(&mut self) {
        let mut repeat = tokio::time::interval(REPEAT);
        let mut buf = [0u8; 2048];
        let mut known: Vec<Device> = Vec::new();
        loop {
            tokio::select! {
                _ = repeat.tick() => self.notify("ssdp:alive", &known).await,
                r = self.devices.changed() => {
                    if r.is_err() {
                        return;
                    }
                    let now = self.devices.borrow_and_update().clone();
                    let only = |a: &[Device], b: &[Device]| a.iter().filter(|d| !b.contains(d)).cloned().collect::<Vec<_>>();
                    self.notify("ssdp:byebye", &only(&known, &now)).await;
                    self.notify("ssdp:alive", &only(&now, &known)).await;
                    known = now;
                }
                r = self.listen.recv_from(&mut buf) => match r {
                    Ok((n, from)) => self.answer(&String::from_utf8_lossy(&buf[..n]), from).await,
                    Err(e) => {
                        tracing::warn!("ssdp: {e}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                },
            }
        }
    }

    pub async fn byebye(&self) {
        let devices = self.devices.borrow().clone();
        self.notify("ssdp:byebye", &devices).await;
    }

    async fn notify(&self, nts: &str, devices: &[Device]) {
        for d in devices {
            for (nt, usn) in d.kinds() {
                let msg = format!(
                    "NOTIFY * HTTP/1.1\r\nHOST: {GROUP}:{PORT}\r\nCACHE-CONTROL: max-age={MAX_AGE}\r\n\
                     LOCATION: {}\r\nNT: {nt}\r\nNTS: {nts}\r\nSERVER: {SERVER}\r\nUSN: {usn}\r\n\r\n",
                    d.location
                );
                if let Err(e) = self.talk.send_to(msg.as_bytes(), SocketAddrV4::new(GROUP, PORT)).await {
                    tracing::warn!("ssdp {nts}: {e}");
                }
            }
        }
    }

    async fn answer(&self, msg: &str, from: SocketAddr) {
        let Some(wanted) = search_target(msg) else { return };
        // answers go to the house only
        if !matches!(from, SocketAddr::V4(a) if a.ip().is_private() || a.ip().is_loopback()) {
            return;
        }
        if wanted == DIAL_SERVICE {
            tracing::debug!("ssdp: DIAL search from {}", from.ip());
        }
        let devices = self.devices.borrow().clone();
        for d in &devices {
            for (st, usn) in d.kinds().into_iter().filter(|(st, _)| wanted == "ssdp:all" || wanted == *st) {
                let msg = format!(
                    "HTTP/1.1 200 OK\r\nCACHE-CONTROL: max-age={MAX_AGE}\r\nEXT:\r\nLOCATION: {}\r\n\
                     SERVER: {SERVER}\r\nST: {st}\r\nUSN: {usn}\r\n\r\n",
                    d.location
                );
                if let Err(e) = self.talk.send_to(msg.as_bytes(), from).await {
                    tracing::warn!("ssdp answer to {from}: {e}");
                }
            }
        }
    }
}

/// The ST of an M-SEARCH, None for anything else.
fn search_target(msg: &str) -> Option<&str> {
    let mut lines = msg.lines();
    if !lines.next()?.starts_with("M-SEARCH ") {
        return None;
    }
    lines.filter_map(|l| l.split_once(':')).find(|(k, _)| k.trim().eq_ignore_ascii_case("ST")).map(|(_, v)| v.trim())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_searches_only() {
        let q =
            "M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nst: urn:dial-multiscreen-org:service:dial:1\r\n\r\n";
        assert_eq!(search_target(q), Some(DIAL_SERVICE));
        assert_eq!(search_target("NOTIFY * HTTP/1.1\r\nST: x\r\n"), None);
        assert_eq!(search_target(""), None);
    }
}
