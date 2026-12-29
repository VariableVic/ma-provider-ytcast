"""
The ytcast plugin in a real Music Assistant with demo players, and a pretend phone that casts to
it through YouTube's real servers. No sound, no YouTube Music account: songs are a silent file.
Needs internet. Run it with tests/in-music-assistant.sh.
"""

import asyncio
import http.server
import logging
import os
import socket
import sys
import tempfile
import threading
import time
import wave
from pathlib import Path

from music_assistant_models.enums import PlaybackState

from music_assistant.mass import MusicAssistant
from music_assistant.providers import ytcast
from music_assistant.providers._demo_player_provider.player import DemoPlayer

logging.basicConfig(level=logging.WARNING, format="     %(levelname)s %(name)s: %(message)s")
for noisy in ("aiosendspin", "pychromecast", "music_assistant.streams", "music_assistant.webserver"):
    logging.getLogger(noisy).setLevel(logging.ERROR)
logging.getLogger("music_assistant.ytcast").setLevel(logging.INFO)
logging.getLogger("music_assistant.YouTube Music Cast").setLevel(logging.INFO)
failed = []
pids = []
calls = []


def check(what, good, extra=""):
    print("ok   " if good else "FAIL ", what, extra, flush=True)
    if not good:
        failed.append(what)


async def until(test, seconds=10):
    end = time.monotonic() + seconds
    while time.monotonic() < end:
        if test():
            return True
        await asyncio.sleep(0.1)
    return False


# --- a demo player that keeps time


def clock(self, state, elapsed):
    self._attr_playback_state = state
    self._attr_elapsed_time, self._attr_elapsed_time_last_updated = elapsed, time.time()
    self.update_state()


async def play_media(self, media):
    self._attr_current_media = media
    clock(self, PlaybackState.PLAYING, 0)


async def pause(self):
    clock(self, PlaybackState.PAUSED, self._attr_elapsed_time + time.time() - self._attr_elapsed_time_last_updated)


async def play(self):
    clock(self, PlaybackState.PLAYING, self._attr_elapsed_time)


DemoPlayer.play_media, DemoPlayer.pause, DemoPlayer.play = play_media, pause, play


async def main():
    tmp = Path(tempfile.mkdtemp())
    with wave.open(str(tmp / "song.wav"), "wb") as w:
        w.setnchannels(1), w.setsampwidth(1), w.setframerate(8000)
        w.writeframes(b"\x80" * 8000 * 300)

    class Files(http.server.SimpleHTTPRequestHandler):
        def translate_path(self, path):
            return str(tmp / "song.wav")

        def log_message(self, *args):
            pass

    http.server.ThreadingHTTPServer.handle_error = lambda *_: None  # ffprobe hangs up early
    files = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Files)
    threading.Thread(target=files.serve_forever, daemon=True).start()
    original = ytcast.YTCastProvider._call

    async def call(self, command, args):
        calls.append((command, dict(args)))
        if "media" in args:
            song = args["media"].removeprefix("ytmusic://track/")
            args = args | {"media": f"http://127.0.0.1:{files.server_port}/{song}.wav"}
        return await original(self, command, args)

    ytcast.YTCastProvider._call = call

    (tmp / "data").mkdir(), (tmp / "cache").mkdir()
    mass = MusicAssistant(str(tmp / "data"), str(tmp / "cache"))
    mass.dev_mode = True  # loads the demo provider
    await mass.start()
    try:
        await run(mass)
    finally:
        await mass.stop()
    try:
        os.kill(pids[-1], 0)
        check("ytcast stops with Music Assistant", False)
    except ProcessLookupError:
        check("ytcast stops with Music Assistant", True)


async def run(mass):
    ip = str(mass.streams.publish_ip)
    for domain in ("_demo_player_provider", "ytcast"):  # what "Add" in the settings does
        step = await mass.config.setup_provider(domain)
        check(f"added {domain}", await until(lambda: mass.get_provider(domain)), str(step)[:200] if not mass.get_provider(domain) else "")
    found = lambda: {p.name[-1]: p.player_id for p in mass.players.all_player_states() if "demo" in p.name.lower()}
    check("demo players", await until(lambda: len(found()) == 2), str(found()))
    p0, p1 = found()["0"], found()["1"]
    prov = mass.get_provider("ytcast")
    prov.logger.setLevel(logging.INFO)
    check("plugin loaded, idle without players", prov and prov._proc is None)

    # the checkbox in the settings of the player
    entries = await mass.config.get_player_config_entries(p0)
    key = f"{mass.get_provider('ytcast').instance_id}||plugin||enabled"
    box = next((e for e in entries if e.key == key), None)
    check("checkbox on the player", box and box.value is False and box.translation_params == ["YouTube Music Cast"], str(box and box.category))
    await mass.translations.ensure_locale_loaded("nl")
    for lang in ("en", "nl"):
        text = lambda k, *a: mass.translations.get_translation(k, lang, *a)
        print("     " + lang + ":", text(box.translation_key and "config_entries.plugin_enable.label", None, box.translation_params),
              "|", text("config_entries.max_volume.label", "ytcast"))
    check("Dutch", mass.translations.get_translation("config_entries.max_volume.label", "nl", "ytcast") == "Maximumvolume")
    await mass.config.save_player_config(p0, {key: True})
    port = lambda p: socket.socket().connect_ex((ip, p)) == 0
    check("starts after ticking it", await until(lambda: prov._proc and port(8840)))
    check("not reloaded", mass.get_provider("ytcast") is prov)
    pid = prov._proc.pid
    await mass.config.save_player_config(p1, {key: True})
    check("second player joins the running program", await until(lambda: port(8841)) and prov._proc.pid == pid)
    await mass.config.save_player_config(p1, {key: False})
    check("and leaves at once", await until(lambda: not port(8841), 5) and prov._proc.pid == pid)

    # cast
    name = mass.players.get_player(p0).name
    calls.clear()
    phone = await asyncio.create_subprocess_exec(sys.executable, "-I", "/w/tests/fake_phone.py", ip, name)
    queue = mass.player_queues.get(p0)
    seen = set()
    while phone.returncode is None:
        if queue.current_item:
            seen.add((queue.state.value, queue.current_item.name))
        await asyncio.sleep(0.1)
    check("phone is happy", phone.returncode == 0)
    names = [c.split("/")[-1] for c, _ in calls]
    print("     asked:", {n: names.count(n) for n in dict.fromkeys(names)})
    check("starts at 5 s", ("player_queues/play_index", 5) in [(c, a.get("seek_position")) for c, a in calls])
    check("resumes at 60 s", ("player_queues/play_index", 60) in [(c, a.get("seek_position")) for c, a in calls])
    check("volume 16", mass.players.get_player(p0).volume_level == 16)
    check("three songs in the queue", len(mass.player_queues.items(p0)) == 3)
    check("stopped after disconnecting", queue.state == PlaybackState.IDLE, str(queue.state))
    try:
        await prov._call("player_queues/stop", {"queue_id": p1})
        check("other players are out of reach", False)
    except ValueError:
        check("other players are out of reach", True)

    # comes back after a crash
    prov._proc.kill()
    check("restarts after a crash", await until(lambda: prov._proc and prov._proc.pid != pid and port(8840), 15))
    await mass.config.save_player_config(p0, {key: False})
    check("stops without players", await until(lambda: prov._proc is None and not port(8840)))
    await mass.config.save_player_config(p0, {key: True})  # for the check after stopping
    check("starts again", await until(lambda: prov._proc and port(8840)))
    pids.append(prov._proc.pid)


asyncio.run(main())
print("FAILED: " + ", ".join(failed) if failed else "all ok")
sys.exit(bool(failed))
