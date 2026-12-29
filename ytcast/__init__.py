"""
YouTube Music Cast for Music Assistant.

The ytcast program (Rust, https://github.com/VariableVic/ma-provider-ytcast) shows the chosen players in the cast list of
the YouTube Music app and follows what the phone asks. This plugin runs it and is its line to
Music Assistant: a message per line over stdin and stdout, in the form of MA's websocket API.
It needs no token that way, and it stops by itself when Music Assistant goes.
"""

from __future__ import annotations

import asyncio
import json
import logging
import platform
import shutil
import time
from contextlib import suppress
from importlib.metadata import PackageNotFoundError, distribution
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from music_assistant.controllers.webserver.helpers.auth_middleware import system_auth_context
from music_assistant.helpers.api import run_api_command
from music_assistant.helpers.config_entries import (
    CONF_CONNECTED_PLAYERS,
    create_connected_players_entry,
)
from music_assistant.helpers.process import get_subprocess_env
from music_assistant.models.plugin import PluginProvider
from music_assistant_models.config_entries import ConfigEntry
from music_assistant_models.enums import ConfigEntryType, EventType
from music_assistant_models.errors import SetupFailedError

if TYPE_CHECKING:
    from music_assistant.mass import MusicAssistant
    from music_assistant.models import ProviderInstanceType
    from music_assistant_models.config_entries import ProviderConfig
    from music_assistant_models.event import MassEvent
    from music_assistant_models.media_items import AudioSource
    from music_assistant_models.provider import ProviderManifest

CONF_MAX_VOLUME = "max_volume"
# all the program may do, and only to the chosen players
COMMANDS = {
    "player_queues/clear",
    "player_queues/delete_item",
    "player_queues/pause",
    "player_queues/play",
    "player_queues/play_index",
    "player_queues/play_media",
    "player_queues/seek",
    "player_queues/stop",
    "players/cmd/volume_mute",
    "players/cmd/volume_set",
}
EVENTS = (
    EventType.PLAYER_ADDED,
    EventType.PLAYER_REMOVED,
    EventType.PLAYER_CONFIG_UPDATED,
    EventType.PLAYER_UPDATED,
    EventType.QUEUE_UPDATED,
    EventType.QUEUE_TIME_UPDATED,
)
MAX_UNREAD = 4 * 1024 * 1024  # bytes the program may lag behind before it counts as stuck


async def setup(
    mass: MusicAssistant, manifest: ProviderManifest, config: ProviderConfig
) -> ProviderInstanceType:
    """Initialize provider(instance) with given configuration."""
    return YTCastProvider(mass, manifest, config, set())


def find_binary() -> str:
    """Return the ytcast program: the one next to this file, or an installed one."""
    machine = {"amd64": "x86_64", "arm64": "aarch64"}.get(platform.machine().lower(), platform.machine())
    bundled = Path(__file__).parent / "bin" / f"ytcast-{platform.system().lower()}-{machine}"
    if bundled.is_file():
        return str(bundled)
    with suppress(PackageNotFoundError):
        # from a wheel; Music Assistant installs those in a folder that is not on the PATH
        for file in distribution("ytcast").files or []:
            if file.name == "ytcast":
                return str(file.locate())
    if installed := shutil.which("ytcast"):
        return installed
    raise SetupFailedError(f"There is no ytcast program for this system ({platform.system()} {machine})")


class YTCastProvider(PluginProvider):
    """Runs ytcast and passes messages between it and Music Assistant."""

    async def handle_async_init(self) -> None:
        self._binary = find_binary()
        self._runner: asyncio.Task[None] | None = None
        self._proc: asyncio.subprocess.Process | None = None
        self._calls: set[asyncio.Task[None]] = set()
        # MA only reads these itself for a plugin from its community catalog
        await self.mass.translations.load_provider_strings(self.domain, str(Path(__file__).parent))

    async def get_config_entries(self) -> tuple[ConfigEntry, ...]:
        return (
            create_connected_players_entry(
                self.mass, cast("list[str]", self.get_config_value(CONF_CONNECTED_PLAYERS) or [])
            ),
            ConfigEntry(
                key=CONF_MAX_VOLUME,
                type=ConfigEntryType.INTEGER,
                label="Maximum volume",
                default_value=60,
                range=(1, 100),
                required=True,
            ),
        )

    async def loaded_in_mass(self) -> None:
        await super().loaded_in_mass()
        if self.config.get_value(CONF_CONNECTED_PLAYERS):
            self._runner = self.mass.create_task(self._keep_running())

    async def update_config(self, config: ProviderConfig, changed_keys: set[str]) -> None:
        """Take over another choice of players without a reload, which would end every cast."""
        if changed_keys != {f"values/{CONF_CONNECTED_PLAYERS}"}:
            await super().update_config(config, changed_keys)
            return
        self.config = config
        if not config.get_value(CONF_CONNECTED_PLAYERS):
            await self._stop_running()
        elif self._runner is None:
            self._runner = self.mass.create_task(self._keep_running())
        else:
            self._send({"event": EventType.PLAYER_CONFIG_UPDATED.value, "object_id": "", "data": None})

    def get_player_audio_sources(self, player_id: str) -> list[AudioSource]:
        """
        Return no sources, but a list: Music Assistant then shows "Enable YouTube Music Cast on
        this player" in the settings of every player (None means not bound to players).
        """
        return []

    async def unload(self, is_removed: bool = False) -> None:
        await self._stop_running()
        if is_removed:
            await asyncio.to_thread(shutil.rmtree, self._state_dir, ignore_errors=True)
        await super().unload(is_removed)

    async def _stop_running(self) -> None:
        if (runner := self._runner) is None:
            return
        self._runner = None
        if not runner.cancelling():  # Music Assistant does it itself when it stops; twice would cut _stop short
            runner.cancel()
        with suppress(asyncio.CancelledError):
            await runner

    @property
    def _state_dir(self) -> Path:
        """Where the program keeps its ports and lounge screens; it makes its files owner-only."""
        return Path(self.mass.storage_path) / "ytcast"

    def _chosen(self) -> set[str]:
        """Return the ids of the chosen players, as they are called now."""
        chosen = cast("list[str]", self.config.get_value(CONF_CONNECTED_PLAYERS) or [])
        return {self.mass.players.resolve_player_id(p) for p in chosen}

    async def _keep_running(self) -> None:
        wait = 5
        while True:
            begin = time.monotonic()
            try:
                code = await self._run()
                self.logger.warning("ytcast stopped (exit code %s)", code)
            except OSError as err:
                self.logger.error("ytcast does not start: %s", err)
            wait = 5 if time.monotonic() - begin > 600 else min(wait * 2, 300)
            await asyncio.sleep(wait)

    async def _run(self) -> int:
        """Run the program until it stops by itself; stop it when this is cancelled."""
        proc = self._proc = await asyncio.create_subprocess_exec(
            self._binary,
            "--stdio",
            *("--ip", str(self.mass.streams.publish_ip)),
            *("--state-dir", str(self._state_dir)),
            *("--max-volume", str(self.config.get_value(CONF_MAX_VOLUME))),
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=get_subprocess_env(),
        )
        unsubscribe = self.mass.subscribe(self._on_event, EVENTS)
        log = asyncio.create_task(self._read_log(cast("asyncio.StreamReader", proc.stderr)))
        try:
            async for line in cast("asyncio.StreamReader", proc.stdout):
                # side by side: looking up a song may not hold up a pause
                task = asyncio.create_task(self._answer(json.loads(line)))
                self._calls.add(task)
                task.add_done_callback(self._calls.discard)
            return await proc.wait()
        finally:
            unsubscribe()
            for task in self._calls:
                task.cancel()
            await self._stop(proc)
            log.cancel()

    async def _stop(self, proc: asyncio.subprocess.Process) -> None:
        """Close its stdin, which makes it say goodbye to the phones and stop."""
        self._proc = None
        if proc.returncode is not None:
            return
        cast("asyncio.StreamWriter", proc.stdin).close()
        try:
            await asyncio.wait_for(proc.wait(), 5)
        except TimeoutError:
            with suppress(ProcessLookupError):
                proc.kill()
            await proc.wait()

    async def _read_log(self, stderr: asyncio.StreamReader) -> None:
        async for raw in stderr:
            level, _, text = raw.decode(errors="replace").strip().partition(" ")
            number = logging.getLevelNamesMapping().get(level.replace("WARN", "WARNING"))
            self.logger.log(number or logging.WARNING, "%s", text if number else f"{level} {text}")

    def _send(self, message: dict[str, Any]) -> None:
        if (proc := self._proc) is None or proc.stdin is None or proc.stdin.is_closing():
            return
        if proc.stdin.transport.get_write_buffer_size() > MAX_UNREAD:
            self.logger.error("ytcast does not read its messages any more; restarting it")
            with suppress(ProcessLookupError):
                proc.kill()
            return
        proc.stdin.write(json.dumps(message).encode() + b"\n")

    def _on_event(self, event: MassEvent) -> None:
        if event.object_id not in self._chosen():
            return
        data: Any = None
        if event.event == EventType.QUEUE_UPDATED:
            data = _queue(event.data)
        elif event.event == EventType.QUEUE_TIME_UPDATED:
            data = event.data
        elif event.event == EventType.PLAYER_UPDATED:
            data = _player(event.data)
        self._send({"event": event.event.value, "object_id": event.object_id, "data": data})

    async def _answer(self, message: dict[str, Any]) -> None:
        reply: dict[str, Any] = {"message_id": message.get("message_id")}
        try:
            reply["result"] = await self._call(message["command"], message.get("args") or {})
        except Exception as err:  # noqa: BLE001 - whatever goes wrong, the program has to hear it
            self.logger.debug("%s: %r", message.get("command"), err)
            reply |= {"error_code": getattr(err, "error_code", 999), "details": str(err) or repr(err)}
        self._send(reply)

    async def _call(self, command: str, args: dict[str, Any]) -> Any:
        chosen = self._chosen()
        if command == "players/all":
            return [_player(p) for p in self.mass.players.all_player_states() if p.player_id in chosen]
        target = args.get("queue_id") or args.get("player_id")
        if target not in chosen:
            raise ValueError(f"{target} is not one of the chosen players")
        if command == "players/get":
            state = self.mass.players.get_player_state(target)
            if state is None:
                raise ValueError(f"player {target} is gone")
            return _player(state)
        if command == "player_queues/get":
            queue = self.mass.player_queues.get(target)
            return _queue(queue) if queue else None
        if command == "player_queues/items":
            items = self.mass.player_queues.items(target, args.get("limit", 500), 0)
            return [
                {"queue_item_id": i.queue_item_id, "added_by_autoplay": i.added_by_autoplay}
                for i in items
            ]
        if command not in COMMANDS or (handler := self.mass.command_handlers.get(command)) is None:
            raise ValueError(f"unknown command {command}")
        with system_auth_context():
            result = run_api_command(self.mass, handler, args)
            if asyncio.iscoroutine(result):
                await result
        return None


def _player(player: Any) -> dict[str, Any]:
    """Return what the program needs to know of a player."""
    return {
        key: getattr(player, key)
        for key in (
            *("player_id", "name", "available", "enabled", "needs_setup"),
            *("volume_level", "volume_muted", "group_volume"),
        )
    }


def _queue(queue: Any) -> dict[str, Any]:
    """Return what the program needs to know of a queue."""
    item = queue.current_item
    return {
        "state": queue.state.value,
        "active": queue.active,
        "ended": queue.ended,
        "elapsed_time": queue.elapsed_time,
        "elapsed_time_last_updated": queue.elapsed_time_last_updated,
        "current_item": item and {"queue_item_id": item.queue_item_id, "duration": item.duration},
    }
