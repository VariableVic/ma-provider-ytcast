#!/usr/bin/env python3
"""Plays the phone against a running ytcast, through YouTube's real servers (about 30 s).

  python3 -I tests/fake_phone.py <this machine's LAN address> <player name> [fake_ma's address]

This plays for real on that player. To test without sound, use rust/examples/fake_ma.rs and give its
address too (http://127.0.0.1:8195): then what Music Assistant was asked is checked as well.
"""
import json, re, socket, sys, threading, time, urllib.error, urllib.parse, urllib.request, uuid

IP, NAME = sys.argv[1:3]
MA = sys.argv[3] if len(sys.argv) > 3 else None
B = "https://www.youtube.com/api/lounge"
ok = True


def check(what, good, extra=""):
    global ok
    ok &= bool(good)
    print(("ok   " if good else "FAIL ") + what, extra, flush=True)


def req(url, data=None, headers={}, timeout=20):
    body = urllib.parse.urlencode(data).encode() if data is not None else None
    try:
        with urllib.request.urlopen(urllib.request.Request(url, body, headers), timeout=timeout) as f:
            return f.status, f.read().decode(), f.headers
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode(), e.headers


# --- find it
s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_IF, socket.inet_aton(IP))
s.settimeout(2)
st = "urn:dial-multiscreen-org:service:dial:1"
s.sendto(f'M-SEARCH * HTTP/1.1\r\nHOST: 239.255.255.250:1900\r\nMAN: "ssdp:discover"\r\nMX: 1\r\nST: {st}\r\n\r\n'.encode(), ("239.255.255.250", 1900))
found = {}
try:
    while True:
        loc = re.search(r"LOCATION: (\S+)", s.recv(2048).decode(), re.IGNORECASE)
        if loc and loc[1] not in found and loc[1].startswith(f"http://{IP}:"):
            _, xml, h = req(loc[1])
            found[loc[1]] = (re.search("<friendlyName>(.*?)<", xml)[1], h["Application-URL"])
except socket.timeout:
    pass
print("     found:", sorted(n for n, _ in found.values()))
apps = next((a for n, a in found.values() if n == NAME), None)
check("player found over SSDP", apps)
if not apps:
    sys.exit(1)

# --- start it, as YouTube Music 9.49 does
code = str(uuid.uuid4())
check("app state before", "<state>" in req(apps + "/YouTube")[1])
t = time.time()
status, _, _ = req(apps + "/YouTube", {"pairingCode": code, "theme": "cl", "topic": "music", "dialLaunch": "browse"}, {"Content-Type": "text/plain"})
check("DIAL start", status == 201, f"HTTP {status} in {time.time() - t:.2f}s")
check("app state running", "<state>running" in req(apps + "/YouTube")[1])
t, tries = time.time(), []
while time.time() - t < 10:  # it can take YouTube a moment to know the code everywhere
    status, body, _ = req(B + "/pairing/get_screen", {"pairing_code": code})
    tries.append(status)
    if status == 200: break
    time.sleep(0.3)
check("pairing code known to YouTube", status == 200, f"HTTP {tries} after {time.time() - t:.2f}s")
if status != 200: sys.exit(1)
token = json.loads(body)["screen"]["loungeToken"]


# --- join as a remote
def frames(body):
    dec, i, out = json.JSONDecoder(), 0, []
    while body[i:].strip():
        i += len(body[i:]) - len(body[i:].lstrip())
        v, i = dec.raw_decode(body, i)
        if isinstance(v, list):
            out += v
    return out


base = dict(device="REMOTE_CONTROL", id=str(uuid.uuid4()), name="fake phone", app="android-phone-13.14.55", theme="m",
            capabilities="que,mus", mdxVersion=3, loungeIdToken=token, VER=8, v=2, t=1)
status, body, _ = req(B + "/bc/bind?" + urllib.parse.urlencode({**base, "RID": 1, "CVER": 1}), {"count": 0})
check("fake phone joined", status == 200, f"HTTP {status}")
got, aid = [], 0
for a, m in frames(body):
    aid = max(aid, a)
    if m[0] == "c": sid = m[1]
    elif m[0] == "S": gs = m[1]
    else: got.append((time.time(), m))
sess = dict(base, SID=sid, gsessionid=gs)
done = False


def listen():
    global aid
    while not done:
        try:
            _, body, _ = req(B + "/bc/bind?" + urllib.parse.urlencode({**sess, "RID": "rpc", "CI": 1, "TYPE": "xmlhttp", "AID": aid}), timeout=30)
            for a, m in frames(body):
                aid = max(aid, a)
                got.append((time.time(), m))
        except Exception as e:
            if not done: print("     listen:", type(e).__name__)


threading.Thread(target=listen, daemon=True).start()
rid = ofs = 1


def tell(name, **fields):
    global rid, ofs
    rid += 1
    data = {"count": 1, "ofs": ofs, "req0__sc": name, **{"req0_" + k: v for k, v in fields.items()}}
    ofs += 1
    begin = time.time()
    st, b, _ = req(B + "/bc/bind?" + urllib.parse.urlencode({**sess, "RID": rid, "AID": aid}), data)
    if st != 200: check(f"send {name}", False, f"HTTP {st} {b[:100]}")
    return begin


def expect(what, since, name, test, wait=8):
    end = time.time() + wait
    while time.time() < end:
        for t, m in got:
            if t >= since and m[0] == name and len(m) > 1 and test(m[1]):
                return check(what, True, f"after {t - since:.2f}s")
        time.sleep(0.1)
    check(what, False, str([m for t, m in got if t >= since])[:400])


ids = ["dQw4w9WgXcQ", "9bZkp7q19f0", "kJQP7kiw5Fk"]
t = tell("setPlaylist", videoId=ids[0], videoIds=",".join(ids), currentIndex=0, currentTime=5, listId="RQtest")
expect("plays the first song", t, "nowPlaying", lambda p: p.get("videoId") == ids[0] and p.get("state") == "1")
t = tell("pause"); expect("pause", t, "onStateChange", lambda p: p["state"] == "2")
t = tell("seekTo", newTime=60); expect("seek", t, "onStateChange", lambda p: float(p["currentTime"]) == 60)
t = tell("play"); expect("resume", t, "onStateChange", lambda p: p["state"] == "1")
t = tell("next"); expect("next", t, "nowPlaying", lambda p: p.get("videoId") == ids[1])
t = tell("previous"); expect("previous", t, "nowPlaying", lambda p: p.get("videoId") == ids[0])
t = tell("setVolume", volume=42); expect("volume", t, "onVolumeChanged", lambda p: p["volume"] == "42")
# dragging the slider: no reports in between, one at the end
time.sleep(1.5)
begin = time.time()
for v in (50, 20, 60, 25, 55, 22, 26, 22, 26, 31):
    tell("setVolume", volume=v)
expect("volume after dragging", begin, "onVolumeChanged", lambda p: p["volume"] == "31")
time.sleep(2.5)
reports = [m[1]["volume"] for t, m in got if t >= begin and m[0] == "onVolumeChanged"]
check("one volume report", reports == ["31"], str(reports))
# the phone's volume buttons: steps, counted from the last report
begin = time.time()
for _ in range(5):
    tell("setVolume", delta=-3, volume=28)
expect("volume buttons add up", begin, "onVolumeChanged", lambda p: p["volume"] == "16")
done = True
rid += 1
st, b, _ = req(B + "/bc/bind?" + urllib.parse.urlencode({**sess, "RID": rid, "AID": aid}),
               {"ui": "true", "TYPE": "terminate", "clientDisconnectReason": "MDX_SESSION_DISCONNECT_REASON_DISCONNECTED_BY_USER"})
check("disconnect as a user", st == 200, f"HTTP {st}")
time.sleep(2)
if MA:
    log = [(e["command"].split("/")[-1], e["args"]) for e in json.loads(req(MA + "/log")[1])]
    names = [c for c, _ in log]
    check("starts at 5 s", any(c == "play_index" and a.get("seek_position") == 5 for c, a in log))
    check("resumes at 60 s", any(c == "play_index" and a.get("seek_position") == 60 for c, a in log))
    check("volume in Music Assistant", [a["volume_level"] for c, a in log if c == "volume_set"][-1] == 16)
    check("stopped after disconnecting", "stop" in names, str(names[-4:]))
sys.exit(not ok)
