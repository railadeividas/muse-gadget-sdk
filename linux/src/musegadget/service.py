# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Keep a paired device connected to its Muse.

Each round fetches the leased VMs with the device token (which also yields a
fresh per-VM bearer), connects to the default VM and serves commands until
the connection ends. Failures back off exponentially. A session that stayed
up for a while resets the backoff. The device token is rotated before it
expires, and immediately if the API rejects it. A VM the edge can't reach
(suspended) is asked to wake, since nothing else wakes it while the device is
its only client.
"""

from __future__ import annotations

import asyncio
import base64
import concurrent.futures
import enum
import json
import logging
import math
import os
import random
import re
import signal
import socket
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field

from musegadget import (
    __version__, config, device_guide, error_report, muse_api, reaper, server_hosts, tls, voice_note,
)
from musegadget.executor import Executor
from musegadget.identity import Identity
from musegadget.link_client import (
    DEFAULT_MODEL_ID, DEFAULT_MODEL_NAME, MAX_CONCURRENT_INVOKES, DeviceDescription, HttpStreamError,
    LinkSession, Outcome, acknowledgement, check_image, check_model,
)
from musegadget.muse_turn import MuseTurn, _acknowledged_message_ids

log = logging.getLogger(__name__)

DEFAULT_NOISE_HOST = server_hosts.NOISE_HOST
BACKOFF_BASE_S = 2.0
BACKOFF_MAX_S = 60.0
AUTH_BACKOFF_MIN_S = 15.0
HEALTHY_SESSION_S = 30.0
HEALTHY_RECONNECT_S = 1.0
UNPAIRED_POLL_S = 30.0
LOCAL_WRITE_TIMEOUT_S = 10
MAX_LOCAL_REQUEST = 4 * 1024 * 1024  # room for a 2 MiB image in base64
MAX_WAIT_S = 600
REPLY_POLL_S = 0.5
CLEANUP_S = 2.0
MAX_HELD_EVENTS = 64
MAX_HELD_TEXT_BYTES = 64 * 1024
_SESSION_ID_RE = re.compile(r"[A-Za-z0-9-]{1,64}")
# A local client's chat history (Service._local_chat_history): the most events one request may ask for, and the
# options it may carry.
MAX_HISTORY_LIMIT = 100
_HISTORY_OPTIONS = frozenset(("op", "session_id", "limit", "before_seq", "after_seq"))
# The chat events a history page keeps: messages, not the steps of an answer.
_HISTORY_EVENTS = frozenset(("message.user", "message.assistant"))
# A local client's voice call (Service._local_voice_call). A call that was hung up, or whose output ended, has this
# long to end the call with Muse and exit; then it is killed.
VOICE_STOP_S = 5.0
VOICE_MAX_TIMEOUT_S = 24 * 3600   # the longest timeout a local request may ask a call for
MAX_VOICE_EVENT = 1024   # bytes in one line of `voice-call --events`
_VOICE_OPTIONS = frozenset((
    "full_duplex", "mic_threshold", "idle_timeout", "overall_timeout", "thread_id", "wake_word", "wake_sensitivity",
    "wake_timeout",
))
_VOICE_EVENTS = frozenset(("listening", "wake_word", "connected", "ended", "stopped", "failed"))
_VOICE_EVENT_FIELDS = ("reason", "listening", "error_type")
_THREAD_ID_RE = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}")
# A local client's voice note (Service._local_voice_note): the events `voice-note --events` reports, and how long
# its command has, once told to send or cancel, to connect, send and exit; then it is stopped like a call.
VOICE_NOTE_FINISH_S = 120.0
_VOICE_NOTE_EVENTS = frozenset(("recording", "connected", "sending", "sent", "too_short", "cancelled", "failed"))
_VOICE_NOTE_EVENT_FIELDS = ("reason", "error_type")
# A local client's wake-word listener (Service._local_wake_word): the events `voice-note --wake-word --events`
# reports. How it ended, when a voice note or call took the microphone from it: TAKEN_OVER.
_WAKE_WORD_EVENTS = frozenset(("listening", "wake_word", "ignored", "recording", "sending", "sent", "too_short",
                               "failed"))
TAKEN_OVER = "taken_over"
# A local client's Bluetooth setup (Service._local_pair): how long it may ask setup to stay open, the outcomes
# `pair --events` reports, and how long the command has to close setup once asked.
PAIR_MIN_TIMEOUT_S = 30
PAIR_MAX_TIMEOUT_S = 1800
PAIR_STOP_S = 10.0
_PAIR_OUTCOMES = frozenset((
    "paired", "already_paired", "invalid_sdk_token", "window_closed", "bluetooth_unavailable",
))
_BLE_NAME_RE = re.compile(r"[A-Za-z0-9_-]{1,32}")
# How often a session checks that its pairing is still the one saved (a local unpair or pairing changes it).
OWNER_POLL_S = 1.0
# Device access tokens live about 4 hours; rotate at 3.
TOKEN_REFRESH_AGE_S = 3 * 3600
# The wait before a refresh token goes again after a failed rotation. After one that may have reached the API with no
# answer kept (muse_api.may_have_rotated()), it holds even a rejected access token's refresh: the server takes a
# refresh token one rotation behind, never two, so a rotation lost again at once would end the pairing.
TOKEN_RETRY_S = 300
# How long a stop (SIGTERM: systemd, OpenRC, dinit, an upgrade's restart) waits for a token rotation under way to save
# its pair: under every supervisor's own stop timeout (dinit and Docker 10 s, OpenRC 30 s, systemd 90 s), so the
# service ends before a SIGKILL could. Past it the service stops anyway with the saved pair whole: the one before the
# rotation, or the rotated one if its answer lands before the process ends.
ROTATION_STOP_WAIT_S = 8.0
# At most one VM wake this often: a VM takes a while to resume, and the
# reconnects meanwhile find it unreachable too. Once the API has refused a
# wake, or has no wake for it (404), asking every 30 s would change nothing.
# A wake the API limits (429) waits its Retry-After, else twice the last such
# wait, from that floor up to WAKE_LIMITED_MAX_S: wakes every 30 s while the
# edge can't route would use up the owner's whole wake budget.
WAKE_INTERVAL_S = 30.0
WAKE_REFUSED_INTERVAL_S = 600.0
WAKE_LIMITED_MAX_S = 3600.0
# Every wake wait runs up to a quarter longer, at random, as on the ESP32: devices that lost their VMs together don't
# all wake them in step.
_wake_jitter = random.random
WAKE_HOLD_VMS = 64   # past this many VMs' wake holds, those that have ended make room (a pairing has few VMs)


def _jittered(seconds: float) -> float:
    return seconds + seconds / 4 * _wake_jitter()


@dataclass
class _WakeHold:
    """One VM's wake hold (``Service._start_wake``)."""
    until: float = float("-inf")   # no wake of this VM before (time.monotonic())
    backoff: float = 0.0           # its last limited wait without a Retry-After (0: none since an answer)
    refusal_logged: bool = False
    missing_logged: bool = False


def select_vm(vms: list[dict], preferred_vm_id: object = None) -> dict | None:
    """The VM to connect to: the one setup named, else the default, else the first.

    ``preferred_vm_id`` is the VM the Muse app was connected to during setup
    (pairing.json), matched against the id a session would connect with
    (``muse_api.vm_session_id()``, as on the ESP32; a VM's name is never an id).
    One that fetch_vms no longer lists (a reset replaced it, say) is passed over
    for the account's default, as on the ESP32
    (``protocols/test-vectors/vm-select-v1.json``).
    """
    if isinstance(preferred_vm_id, str) and preferred_vm_id:
        for vm in vms:
            if muse_api.vm_session_id(vm) == preferred_vm_id:
                return vm
    return next((v for v in vms if v.get("is_default")), vms[0] if vms else None)


class Rotation(enum.Enum):
    """How a device token rotation (rotate_tokens()) ended."""
    SAVED = "saved"             # the rotated pair is saved
    REFUSED = "refused"         # the API refused the refresh token (401) and no earlier rotation of it was cut short
    REFUSED_AFTER_CUT = "refused_after_cut"   # refused, after a rotation of that token was cut short or unanswered
    NOT_USED = "not_used"       # the API never used the token: it can go again
    UNANSWERED = "unanswered"   # the API may have rotated the pair with no answer kept: it goes again only later
    REPLACED = "replaced"       # the pairing was removed or replaced meanwhile: nothing was saved


def rotate_tokens(pairing: dict, node_id: str, api: str, sdk_token: str | None) -> tuple[Rotation, dict | None]:
    """Rotate ``pairing``'s device tokens, blocking: journal the rotation (config.begin_rotation()), send the one
    refresh request, and save the rotated pair atomically and durably the moment it arrives, from this thread, so
    whatever awaits the result (a stopping or cancelled service) can't lose it. Never raises for the network or the
    disk: a rotation that can't journal doesn't start, and a pair that can't be saved leaves the journal."""
    with config.owner_lock():
        if config.load_json(config.PAIRING_FILE) != pairing:
            return Rotation.REPLACED, None
        try:
            cut_before = config.begin_rotation(pairing)
        except OSError as exc:
            log.warning("token rotation not started: its journal can't be saved (%s)", type(exc).__name__)
            return Rotation.NOT_USED, None
    tokens, status = muse_api.refresh_device_token(pairing["refresh_token"], node_id, api, sdk_token)
    if tokens:
        rotated = {
            **pairing,
            "access_token": tokens["access_token"],
            "refresh_token": tokens["refresh_token"],
            "access_token_saved_at": int(time.time()),
            # The same owner: one saved before pairings had ids keeps the one its old token named, so what acts
            # for it meanwhile (a voice call) carries on.
            "pairing_id": config.pairing_owner(pairing),
        }
        with config.owner_lock():
            if config.load_json(config.PAIRING_FILE) != pairing:
                log.warning("pairing changed while its token rotated; not saving the rotated one")
                return Rotation.REPLACED, None
            try:
                config.save_json(config.PAIRING_FILE, rotated)
            except OSError as exc:
                # The journal stays: the token this pairing still has may now be one behind.
                log.error("rotated device token not saved (%s); the saved pair is the one before",
                          type(exc).__name__)
                return Rotation.UNANSWERED, None
            config.end_rotation()
        log.info("device token rotated")
        return Rotation.SAVED, rotated
    if status == 401:
        return (Rotation.REFUSED_AFTER_CUT if cut_before else Rotation.REFUSED), None
    if muse_api.may_have_rotated(status):
        log.warning("token rotation had no answer the device could keep; its token goes again later")
        return Rotation.UNANSWERED, None
    if not cut_before:
        with config.owner_lock():
            if config.load_json(config.PAIRING_FILE) == pairing:
                config.end_rotation()   # only this attempt journalled it, and it provably didn't use the token
    return Rotation.NOT_USED, None


def _rotation_thread(pairing: dict, node_id: str, api: str, sdk_token: str | None) -> concurrent.futures.Future:
    """rotate_tokens() on a thread of its own, a daemon one: a stop that has waited ROTATION_STOP_WAIT_S ends the
    process without it, where an executor's thread would hold the exit until the request ends."""
    future: concurrent.futures.Future = concurrent.futures.Future()
    future.set_running_or_notify_cancel()   # cancelling what awaits it never cancels the rotation

    def run() -> None:
        try:
            future.set_result(rotate_tokens(pairing, node_id, api, sdk_token))
        except BaseException as exc:   # handed to whoever awaits it
            future.set_exception(exc)

    threading.Thread(target=run, name="musegadget-token-rotation", daemon=True).start()
    return future


def forget_owner_of(pairing: dict) -> None:
    """The owner of `pairing` is gone: their state goes (config.forget_owner), unless the device was paired again
    while the session that heard it ran, whose new owner's state stays."""
    if not config.forget_owner(pairing=pairing):
        log.warning("paired again meanwhile: the new pairing and its state stay")

@dataclass
class Backoff:
    failures: int = 0
    floor: float = 0.0

    def next_delay(self) -> float:
        # The delay saturates at BACKOFF_MAX_S after a handful of failures, so
        # cap the exponent: 2 ** failures stops converting to a float at 1024,
        # about 17 hours into an outage at the 60 s ceiling.
        delay = min(BACKOFF_BASE_S * 2.0 ** min(self.failures, 16), BACKOFF_MAX_S)
        self.failures += 1
        return max(delay, self.floor)

    def reset(self) -> None:
        self.failures = 0
        self.floor = 0.0


def voice_call_arguments(request: dict, vm_id: str) -> list[str]:
    """The ``voice-call`` arguments of a local ``voice_call`` request.

    A request chooses how the call listens and when it gives up. It never chooses what the command runs, reads or
    writes (no wake model, WAV file, video output or app id), and never the VM: the call goes to ``vm_id``, the one
    the service is connected to. Every value goes as ``--option=value``, so none is ever read as another option.
    Raises ValueError naming the option that is wrong.
    """
    unknown = sorted(set(request) - _VOICE_OPTIONS - {"op"})
    if unknown:
        raise ValueError(f"voice_call has no option {unknown[0]!r}")
    arguments = ["voice-call", "--live", "--events", f"--vm-id={vm_id}"]
    for name in ("full_duplex", "wake_word"):
        value = request.get(name, False)
        if not isinstance(value, bool):
            raise ValueError(f"{name} must be true or false")
        if value:
            arguments.append("--" + name.replace("_", "-"))
    threshold = request.get("mic_threshold", 0)
    if isinstance(threshold, bool) or not isinstance(threshold, int) or not 0 <= threshold <= 32767:
        raise ValueError("mic_threshold must be a whole number from 0 to 32767")
    if threshold:
        arguments.append(f"--mic-threshold={threshold}")
    for name in ("idle_timeout", "overall_timeout", "wake_timeout"):
        value = request.get(name)
        if value is None:
            continue
        # Not NaN or infinity either: neither is within the range.
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 < value <= VOICE_MAX_TIMEOUT_S:
            raise ValueError(f"{name} must be seconds above 0, at most {VOICE_MAX_TIMEOUT_S}")
        arguments.append(f"--{name.replace('_', '-')}={value}")
    sensitivity = request.get("wake_sensitivity", "default")
    if not isinstance(sensitivity, str) or sensitivity not in ("low", "default", "high"):
        raise ValueError("wake_sensitivity must be low, default or high")
    if sensitivity != "default":
        arguments.append(f"--wake-sensitivity={sensitivity}")
    if not request.get("wake_word", False) and (sensitivity != "default" or request.get("wake_timeout") is not None):
        raise ValueError("wake_sensitivity and wake_timeout need wake_word")
    thread_id = request.get("thread_id")
    if thread_id is not None:
        if not (isinstance(thread_id, str) and _THREAD_ID_RE.fullmatch(thread_id)):
            raise ValueError("thread_id must be letters, digits, dots, colons, dashes and underscores")
        arguments.append(f"--thread-id={thread_id}")
    return arguments


def voice_event(line: bytes) -> dict | None:
    """One line of ``voice-call --events`` as the event a local client gets, or None for any other line. Only the
    fields the command defines go on, and only as words and flags."""
    try:
        event = json.loads(line)
    except ValueError:
        return None
    if not isinstance(event, dict) or not isinstance(event.get("event"), str) or event["event"] not in _VOICE_EVENTS:
        return None
    fields = {name: event[name] for name in _VOICE_EVENT_FIELDS if isinstance(event.get(name), (str, bool))}
    return {"event": event["event"], **fields}


_NOTE_OPTIONS = frozenset(("op", "session_id", "max_seconds", "min_ms", "wearable", "message"))
_WAKE_WORD_OPTIONS = _NOTE_OPTIONS | {"sensitivity", "speech_timeout_ms", "end_silence_ms"}


def voice_note_arguments(request: dict, vm_id: str) -> list[str]:
    """The ``voice-note`` arguments of a local ``voice_note`` request.

    A request chooses the side chat, how long the note may last and how short it may be, whether Muse answers
    as to a wearable, and a text that goes with the audio (``message``, such as the language it is spoken in).
    It never chooses the VM: the note goes to ``vm_id``, the one the service is connected to.
    Every value goes as ``--option=value``, so none is ever read as another option. Raises ValueError naming the
    option that is wrong.
    """
    unknown = sorted(set(request) - _NOTE_OPTIONS)
    if unknown:
        raise ValueError(f"voice_note has no option {unknown[0]!r}")
    return _note_options(request, ["voice-note", "--live", "--events", f"--vm-id={vm_id}"])


def wake_word_arguments(request: dict, vm_id: str) -> list[str]:
    """The ``voice-note --wake-word`` arguments of a local ``wake_word`` request.

    A request chooses what a voice note's request does (``voice_note_arguments``; ``max_seconds`` here limits the
    speech after the wake), and the detector's ``sensitivity`` (low, default or high), how long speech may take to
    start after the wake (``speech_timeout_ms``) and how much silence ends a note (``end_silence_ms``). Never the VM
    or a wake-word model. Raises ValueError naming the option that is wrong.
    """
    unknown = sorted(set(request) - _WAKE_WORD_OPTIONS)
    if unknown:
        raise ValueError(f"wake_word has no option {unknown[0]!r}")
    arguments = _note_options(request, ["voice-note", "--live", "--events", "--wake-word", f"--vm-id={vm_id}"])
    sensitivity = request.get("sensitivity")
    if sensitivity is not None:
        if not isinstance(sensitivity, str) or sensitivity not in voice_note.WAKE_SENSITIVITIES:
            raise ValueError("sensitivity must be low, default or high")
        arguments.append(f"--wake-sensitivity={sensitivity}")
    for name, low, high, option in (
        ("speech_timeout_ms", voice_note.MIN_SPEECH_TIMEOUT_MS, voice_note.MAX_SPEECH_TIMEOUT_MS,
         "--speech-timeout-ms"),
        ("end_silence_ms", voice_note.MIN_END_SILENCE_MS, voice_note.MAX_END_SILENCE_MS, "--end-silence-ms"),
    ):
        value = request.get(name)
        if value is not None:
            if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
                raise ValueError(f"{name} must be a whole number from {low} to {high}")
            arguments.append(f"{option}={value}")
    return arguments


def _note_options(request: dict, arguments: list[str]) -> list[str]:
    """``arguments`` with the options a voice note's request chose (session_id, max_seconds, min_ms, wearable,
    message)."""
    session_id = request.get("session_id")
    if session_id is not None:
        if not (isinstance(session_id, str) and _SESSION_ID_RE.fullmatch(session_id)):
            raise ValueError("session_id must be letters, digits and dashes")
        arguments.append(f"--session-id={session_id}")
    seconds = request.get("max_seconds")
    if seconds is not None:
        # Not NaN or infinity either: neither is within the range.
        if isinstance(seconds, bool) or not isinstance(seconds, (int, float)) \
                or not voice_note.MIN_SECONDS <= seconds <= voice_note.MAX_SECONDS:
            raise ValueError(f"max_seconds must be seconds from {voice_note.MIN_SECONDS:g} "
                             f"to {voice_note.MAX_SECONDS:g}")
        arguments.append(f"--max-seconds={seconds}")
    min_ms = request.get("min_ms")
    if min_ms is not None:
        if isinstance(min_ms, bool) or not isinstance(min_ms, int) or not 0 <= min_ms <= voice_note.MAX_MIN_MS:
            raise ValueError(f"min_ms must be a whole number from 0 to {voice_note.MAX_MIN_MS}")
        arguments.append(f"--min-ms={min_ms}")
    wearable = request.get("wearable", False)
    if not isinstance(wearable, bool):
        raise ValueError("wearable must be true or false")
    if wearable:
        arguments.append("--wearable")
    message = request.get("message")
    if message is not None:
        if not isinstance(message, str) or len(message) > voice_note.MAX_MESSAGE_CHARS \
                or not voice_note.one_line(message):
            raise ValueError(f"message must be one line of at most {voice_note.MAX_MESSAGE_CHARS} characters")
        if message.strip():
            arguments.append(f"--message={message}")
    return arguments


def voice_note_event(line: bytes) -> dict | None:
    """One line of ``voice-note --events`` as the event a local client gets, or None for any other line. Only the
    fields the command defines go on: words, a length in seconds and a message id."""
    return _note_event(line, _VOICE_NOTE_EVENTS)


def wake_word_event(line: bytes) -> dict | None:
    """One line of ``voice-note --wake-word --events`` as the event a local client gets, or None for any other
    line, with the same fields as ``voice_note_event``."""
    return _note_event(line, _WAKE_WORD_EVENTS)


def _note_event(line: bytes, events: frozenset) -> dict | None:
    try:
        event = json.loads(line)
    except ValueError:
        return None
    if not isinstance(event, dict) or not isinstance(event.get("event"), str) or event["event"] not in events:
        return None
    fields = {name: event[name] for name in _VOICE_NOTE_EVENT_FIELDS if isinstance(event.get(name), str)}
    seconds = event.get("seconds")
    if not isinstance(seconds, bool) and isinstance(seconds, (int, float)) and math.isfinite(seconds) \
            and seconds >= 0:
        fields["seconds"] = seconds
    message_id = event.get("message_id")
    if isinstance(message_id, str) and voice_note.MESSAGE_ID_RE.fullmatch(message_id):
        fields["message_id"] = message_id
    return {"event": event["event"], **fields}


def _voice_note_word(control: asyncio.Future) -> str:
    """What a voice note's client asked for with its one further line: ``send`` for ``{"action": "send"}``,
    ``cancel`` for anything else, a line too long or the connection's end."""
    if control.cancelled() or control.exception() is not None:
        return "cancel"
    try:
        request = json.loads(control.result())
    except ValueError:
        return "cancel"
    return "send" if isinstance(request, dict) and request.get("action") == "send" else "cancel"


def _tell_voice_note(process: subprocess.Popen, word: str) -> None:
    """Pass ``send`` or ``cancel`` on to a voice note's command as its one control line, then close its standard
    input, so a command that has not read it yet reads the line and then the end (cancel)."""
    if process.stdin is None or process.stdin.closed:
        return
    try:
        process.stdin.write(word.encode() + b"\n")
        process.stdin.flush()
    except (OSError, ValueError):   # the command has gone
        pass
    try:
        process.stdin.close()
    except OSError:
        pass


def pair_arguments(request: dict) -> list[str]:
    """The ``pair`` arguments of a local ``pair`` request.

    A request chooses only how long setup stays open (``timeout``, whole seconds). It can never pass ``--force``:
    a program on this device must not replace the pairing of a device that has one. Raises ValueError naming the
    option that is wrong.
    """
    unknown = sorted(set(request) - {"op", "timeout"})
    if unknown:
        raise ValueError(f"pair has no option {unknown[0]!r}")
    arguments = ["pair", "--events"]
    timeout = request.get("timeout")
    if timeout is not None:
        if isinstance(timeout, bool) or not isinstance(timeout, int) \
                or not PAIR_MIN_TIMEOUT_S <= timeout <= PAIR_MAX_TIMEOUT_S:
            raise ValueError(f"timeout must be whole seconds from {PAIR_MIN_TIMEOUT_S} to {PAIR_MAX_TIMEOUT_S}")
        arguments.append(f"--timeout={timeout}")
    return arguments


def pair_event(line: bytes) -> dict | None:
    """One line of ``pair --events`` as the event a local client gets, or None for any other line: ``open`` with
    the Bluetooth name to choose in the Muse app and how long setup stays open, or ``ended`` with its outcome."""
    try:
        event = json.loads(line)
    except ValueError:
        return None
    if not isinstance(event, dict):
        return None
    if event.get("event") == "open":
        name, timeout = event.get("ble_name"), event.get("timeout_s")
        if isinstance(name, str) and _BLE_NAME_RE.fullmatch(name) and type(timeout) is int and timeout > 0:
            return {"event": "open", "ble_name": name, "timeout_s": timeout}
    if event.get("event") == "ended" and isinstance(event.get("outcome"), str) and event["outcome"] in _PAIR_OUTCOMES:
        return {"event": "ended", "outcome": event["outcome"]}
    return None


class _VoiceCommand:
    """The command one local client's voice call, or Bluetooth setup, runs in."""

    def __init__(self, process: subprocess.Popen, stop_s: float = VOICE_STOP_S) -> None:
        self.process = process
        self._stop_s = stop_s
        self._hung_up = False

    async def end(self, hang_up: bool) -> int:
        """The command's exit status. ``hang_up`` asks it to stop first (SIGINT, once: a second one would cut short
        its end-call to Muse). A command still there ``stop_s`` later is killed."""
        if hang_up and not self._hung_up:
            self._hung_up = True
            self._send(signal.SIGINT)
        try:
            return await asyncio.to_thread(self.process.wait, self._stop_s)
        except subprocess.TimeoutExpired:
            log.warning("a local client's command did not end in %g s; killing it", self._stop_s)
        self._send(signal.SIGKILL)
        return await asyncio.to_thread(self.process.wait)

    def _send(self, signum: int) -> None:
        try:
            self.process.send_signal(signum)
        except ProcessLookupError:
            pass


@dataclass
class Service:
    identity: Identity
    executor: Executor
    sdk_token: str | None = None
    display_name: str = field(default_factory=socket.gethostname)
    # What the device is (protocols/DEVICE.md). describe() registers these and
    # sizes the commands with them; guide None leaves out device.guide.
    model_id: str = DEFAULT_MODEL_ID
    model_name: str = DEFAULT_MODEL_NAME
    guide: str | None = field(default_factory=device_guide.default_guide)
    _stop: asyncio.Event = field(default_factory=asyncio.Event)
    _last_refresh_attempt: float = float("-inf")
    # The refresh token (config.token_hash()) of the last rotation that may have reached the API unanswered, and when:
    # it goes again only TOKEN_RETRY_S later, even for a rejected access token.
    _unanswered: tuple[str, float] = ("", float("-inf"))
    _next_wake: float = float("-inf")   # no wake of any VM before (the 30 s floor)
    _wake_task: asyncio.Task | None = None
    _wake_holds: dict = field(default_factory=dict)   # VM id -> _WakeHold
    _wake_owner: object = None   # whose wakes the floor and holds are: another owner's start afresh
    _sdk_token_change_warned: bool = False
    _current: LinkSession | None = None
    _owner: object = None   # config.pairing_owner() of the pairing _current runs with
    _owner_gone: bool = False   # the last session ended because its pairing was removed or replaced
    _invoke_slots: asyncio.Semaphore = field(
        default_factory=lambda: asyncio.Semaphore(MAX_CONCURRENT_INVOKES), init=False, repr=False,
    )
    # One waiting request at a time per chat: Muse's replies don't name the
    # message they answer, so two waits on one chat would take each other's.
    _reply_waits: dict[str, tuple[asyncio.Lock, int]] = field(default_factory=dict, init=False, repr=False)
    _voice_call: bool = field(default=False, init=False, repr=False)   # a local client's voice call is running
    _voice_note: bool = field(default=False, init=False, repr=False)   # a local client's voice note is under way
    # A local client's wake-word listener holds the microphone: set its takeover event to make it let go, and wait
    # for its released event (Service._take_from_wake_word).
    _wake_word: bool = field(default=False, init=False, repr=False)
    _wake_takeover: asyncio.Event | None = field(default=None, init=False, repr=False)
    _wake_released: asyncio.Event | None = field(default=None, init=False, repr=False)
    _pairing: bool = field(default=False, init=False, repr=False)   # a local client holds Bluetooth setup open
    _vm_asleep: bool = field(default=False, init=False, repr=False)   # the last session found the VM unreachable
    _wake_refused: bool = field(default=False, init=False, repr=False)   # the API refused this device's last wake

    def __post_init__(self) -> None:
        check_model(self.model_id, self.model_name, self.guide)

    def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        try:
            self.describe()
        except ValueError as exc:
            log.error("invalid device description: %s", exc)
            raise
        tls.client_context()    # raises tls.TrustStoreError before any connection
        try:
            await self._keep_connected()
        finally:
            if self._wake_task is not None:
                self._wake_task.cancel()
                await asyncio.gather(self._wake_task, return_exceptions=True)

    async def _keep_connected(self) -> None:
        backoff = Backoff()
        token_rejected = False
        while not self._stop.is_set():
            pairing = config.load_json(config.PAIRING_FILE)
            if not pairing:
                log.info("not paired; run `musegadget pair` to set up")
                await self._sleep(UNPAIRED_POLL_S)
                continue
            problem = config.pairing_problem(pairing)
            if problem is not None:
                log.warning("%s Run `musegadget pair --force` to pair again.", problem)
                await self._sleep(UNPAIRED_POLL_S)
                continue
            # The node id this pairing was made for (identity.py): what
            # describe() registers and a token refresh names.
            self.identity = self.identity.for_pairing(pairing)
            self._warn_if_sdk_token_changed(pairing)
            refreshed = await self._maybe_refresh(pairing)
            if self._stop.is_set():
                return   # a rotation under way had its bounded wait (_await_rotation)
            if refreshed is None:
                if config.load_json(config.PAIRING_FILE) == pairing:   # unchanged: try again later
                    await self._sleep(TOKEN_RETRY_S)
                continue
            pairing = refreshed

            api = muse_api.api_root(pairing.get("api_url_v2", ""))
            vms, status = await asyncio.to_thread(
                muse_api.fetch_vms_with_status, pairing["access_token"], api,
            )
            if not config.pairing_is(config.pairing_owner(pairing)):
                continue   # removed or replaced during the lookup: read the one there is now, whatever it answered
            if status == 401:
                log.warning("device token rejected by the API; refreshing")
                if await self._maybe_refresh(pairing, force=True) is None:
                    if self._stop.is_set():
                        return
                    if config.load_json(config.PAIRING_FILE) == pairing:   # else changed meanwhile: read it now
                        await self._sleep(TOKEN_RETRY_S)
                elif token_rejected:
                    # Allow one immediate retry with the first refreshed token.
                    # Repeated rejection must not spin through successful refreshes.
                    backoff.floor = AUTH_BACKOFF_MIN_S
                    await self._sleep(backoff.next_delay())
                token_rejected = True
                continue
            token_rejected = False
            vm = select_vm(vms, pairing.get("preferred_vm_id"))
            if vm is None:
                await self._sleep(backoff.next_delay())
                continue

            outcome, lasted = await self._session(vm, pairing)
            if (self._owner_gone or not config.pairing_is(config.pairing_owner(pairing))) and not self._stop.is_set():
                continue   # the pairing was removed or replaced: read the one there is now
            if outcome is Outcome.STOPPED:
                return
            if outcome is Outcome.UNPAIRED:
                forget_owner_of(pairing)
                log.warning("pairing removed; run `musegadget pair` to set up again")
                continue
            # For a local client (``_local_pairing``): the edge couldn't reach the VM, which is what a suspended VM
            # looks like. Any other ending (a session that ran, or failed otherwise) says it is not that.
            self._vm_asleep = outcome is Outcome.UNREACHABLE
            healthy = lasted >= HEALTHY_SESSION_S
            if healthy:
                backoff.reset()
            if outcome in (Outcome.AUTH_REJECTED, Outcome.FORBIDDEN):
                backoff.floor = AUTH_BACKOFF_MIN_S
            if outcome is Outcome.UNREACHABLE:
                self._start_wake(vm, pairing, api)
            delay = (HEALTHY_RECONNECT_S if healthy and outcome is Outcome.CLOSED
                     else backoff.next_delay())
            log.info("reconnecting in %.0fs", delay)
            await self._sleep(delay)

    def describe(self) -> DeviceDescription:
        """Describe the device to register with Muse for each session."""
        model = {"model_id": self.model_id, "model_name": self.model_name, "guide": self.guide}
        return DeviceDescription(
            node_id=self.identity.node_id,
            display_name=self.display_name,
            version=__version__,
            commands=self.executor.specs(node_id=self.identity.node_id,
                                         display_name=self.display_name, version=__version__, **model),
            **model,
        )

    def run_command(self, name: str, params: dict, timeout_ms: int | None = None) -> dict:
        """Handle one command from Muse. LinkSession calls this in a worker thread."""
        return self.executor.run(name, params, timeout_ms)

    async def serve(self, session: LinkSession, vm: dict, stop: asyncio.Event) -> Outcome:
        """Run one session until it ends or ``stop`` is set, and return how it ended.

        ``stop`` is set when the service stops, or when the pairing is removed or
        replaced (``musegadget unpair``, ``musegadget pair --force``), so the
        session never runs on for an owner who is gone.
        Override to run the gadget's own work beside ``session.run(stop)``.
        Clean up that work before returning the session's outcome. An active
        local message socket forwards to this session while it is registered.
        """
        return await session.run(stop)

    async def _session(self, vm: dict, pairing: dict) -> tuple[Outcome, float]:
        self._owner_gone = False   # this attempt's own: a VM it can't name backs off as any failure does
        if not muse_api.vm_session_id(vm):
            log.warning("the VM chosen has no id a session can name; trying again later")
            return Outcome.CLOSED, 0.0
        owner = config.pairing_owner(pairing)
        session = LinkSession(
            noise_host=server_hosts.noise_host(pairing.get("noise_host")),
            vm_id=muse_api.vm_session_id(vm),
            vm_auth_token=vm["vm_auth_token"],
            device=self.describe(),
            run_command=self.run_command,
            invoke_slots=self._invoke_slots,
            # Nothing goes on it, and none of its commands starts, once its pairing is removed or replaced.
            owner_guard=lambda: config.pairing_is(owner),
        )
        log.info("connecting to %s", vm["vm_name"] or vm["vm_id"])
        started = time.monotonic()
        self._owner = owner
        self._owner_gone = False
        self._current = session
        stop = asyncio.Event()
        watcher = asyncio.ensure_future(self._watch_owner(session, stop))
        crash = error_report.pending_message()
        reporter = asyncio.ensure_future(self._report_crash(session, crash)) if crash else None
        try:
            outcome = await self.serve(session, vm, stop)
        except Exception as exc:
            log.warning("session failed: %s: %s", type(exc).__name__, exc)
            outcome = Outcome.CLOSED
        finally:
            self._current = None
            for task in (watcher, reporter):
                if task is not None:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        lasted = time.monotonic() - (session.registered_at or time.monotonic())
        log.info("session ended: %s after %.0fs", outcome.value, time.monotonic() - started)
        return outcome, lasted

    def _owner_unchanged(self) -> bool:
        """Whether the pairing saved is still the one the session runs with (a token rotation keeps its owner)."""
        return config.pairing_is(self._owner)

    async def _watch_owner(self, session: LinkSession, stop: asyncio.Event) -> None:
        """Ends the session the moment the service stops or its pairing is removed or replaced: routing to it stops
        at once, and the loop reads the pairing there is now."""
        while True:
            if self._stop.is_set():
                stop.set()
                return
            if not self._owner_unchanged():
                self._owner_gone = True
                if self._current is session:
                    self._current = None
                log.warning("pairing removed or replaced; ending the session")
                stop.set()
                return
            try:
                await asyncio.wait_for(self._stop.wait(), OWNER_POLL_S)
            except asyncio.TimeoutError:
                pass

    def _routable(self) -> LinkSession | None:
        """The registered session local messages go to, if its pairing is still the saved one."""
        session = self._current
        if session is None or session.registered_at is None or not self._owner_unchanged():
            return None
        return session

    async def _report_crash(self, session: LinkSession, message: dict) -> None:
        """Send the previous run's crash report once this session registers.

        It stays saved until a send succeeds, so a session that ends first
        leaves it for the next one.
        """
        await session.registered.wait()
        try:
            await session.send(message)
        except Exception as exc:
            log.info("could not report the previous crash: %s", type(exc).__name__)
            return
        error_report.mark_sent()
        log.info("reported the previous crash to the Muse")

    def _start_wake(self, vm: dict, pairing: dict, api: str) -> None:
        """Ask the Muse API to wake the VM the edge couldn't reach, without waiting for the answer: the reconnect's
        backoff runs meanwhile. At most once per WAKE_INTERVAL_S, whichever VM; for one VM, WAKE_REFUSED_INTERVAL_S
        after a refusal or a 404, and after a limit (429) its Retry-After or the growing backoff (``_limited_wait``).
        The floor and the holds are one owner's: another owner's start afresh."""
        owner = config.pairing_owner(pairing)
        if owner != self._wake_owner:   # another owner's limits and holds were never this one's
            self._wake_owner = owner
            self._next_wake = float("-inf")
            self._wake_holds = {}
        now = time.monotonic()
        if now < self._wake_due(muse_api.vm_session_id(vm)) or (
                self._wake_task is not None and not self._wake_task.done()):
            return
        self._next_wake = now + _jittered(WAKE_INTERVAL_S)
        self._wake_task = asyncio.ensure_future(self._wake(vm, pairing, api, owner))

    def _wake_hold(self, vm_id: str) -> _WakeHold:
        """The VM's hold, kept from now on. A hold that hasn't ended is never dropped for room."""
        hold = self._wake_holds.get(vm_id)
        if hold is None:
            if len(self._wake_holds) >= WAKE_HOLD_VMS:
                now = time.monotonic()
                self._wake_holds = {k: h for k, h in self._wake_holds.items() if h.until > now}
            hold = self._wake_holds[vm_id] = _WakeHold()
        return hold

    def _wake_due(self, vm_id: str) -> float:
        """When the next wake of this VM may go (time.monotonic())."""
        hold = self._wake_holds.get(vm_id)
        return max(self._next_wake, hold.until if hold is not None else float("-inf"))

    async def _wake(self, vm: dict, pairing: dict, api: str, owner: object = None) -> None:
        if owner is None:
            owner = config.pairing_owner(pairing)
        vm_id = muse_api.vm_session_id(vm)

        def send() -> muse_api.WakeAnswer | None:
            # Never for a pairing removed or replaced since the session ended, nor once the service is stopping (a
            # cancelled wake's worker thread runs on): the last checks before sending.
            if not config.pairing_is(owner) or self._stop.is_set():
                return None
            return muse_api.wake_vm(pairing["access_token"], vm_id, api)

        answer = await asyncio.to_thread(send)
        # Another owner's wakes by now: this answer holds nothing off for them. One that lands before the service
        # has seen the new owner is still the old owner's, and goes with the rest of it at the new owner's first wake.
        if answer is None or owner != self._wake_owner:
            return
        status = answer.status
        hold = self._wake_hold(vm_id)
        hold.until = float("-inf")   # this answer decides the VM's next hold
        # None of these leaves anything to the device token: only fetch_vms decides that.
        if status == 429 or (status == 503 and answer.retry_after is not None):
            wait = self._limited_wait(hold, answer.retry_after)
            hold.until = time.monotonic() + _jittered(wait)
            log.warning("the Muse API limited VM wakes (HTTP %d); the next in %d s or later", status, round(wait))
            return
        if status is not None and (200 <= status < 300 or status in (401, 403, 404)):
            hold.backoff = 0.0   # the API's word on the wake: the limit is over (other answers say nothing)
            self._wake_refused = status in (401, 403, 404)
        if status in (401, 403, 404):
            hold.until = time.monotonic() + _jittered(WAKE_REFUSED_INTERVAL_S)
            if status == 404 and not hold.missing_logged:
                hold.missing_logged = True
                log.warning("the Muse API has no wake for this device's Muse (HTTP 404); opening the Muse app wakes it")
            elif status != 404 and not hold.refusal_logged:
                hold.refusal_logged = True
                log.warning("the Muse API didn't let this device wake its Muse (HTTP %d); "
                            "opening the Muse app wakes it", status)
        elif status is not None:
            log.info("asked the Muse API to wake the VM: HTTP %d", status)

    @staticmethod
    def _limited_wait(hold: _WakeHold, retry_after: float | None) -> float:
        """How long a limited wake (429, or 503 with a Retry-After) holds the next off, before its jitter: its
        Retry-After, at least WAKE_INTERVAL_S and at most WAKE_LIMITED_MAX_S; without one, twice the last such wait
        (the first: twice the floor)."""
        if retry_after is not None:
            return min(max(retry_after, WAKE_INTERVAL_S), WAKE_LIMITED_MAX_S)
        hold.backoff = min((hold.backoff or WAKE_INTERVAL_S) * 2, WAKE_LIMITED_MAX_S)
        return hold.backoff

    def _warn_if_sdk_token_changed(self, pairing: dict) -> None:
        """Muse records a device's SDK token only when it pairs, so a token set
        afterwards takes effect only once the device pairs again."""
        paired = pairing.get("sdk_token_hint")
        if self._sdk_token_change_warned or paired is None:
            return
        if paired != config.sdk_token_hint(self.sdk_token):
            self._sdk_token_change_warned = True
            log.warning("paired with another SDK token, not this one; run `musegadget pair --force` "
                        "to use it")

    async def _maybe_refresh(self, pairing: dict, force: bool = False) -> dict | None:
        """Return current pairing, rotating tokens first if they are due.

        Returns None only when a due refresh failed and the old token should
        not be used yet; the pairing is removed when its refresh token was
        refused, and held (config.hold_pairing()) when a rotation of that
        token was cut short or went unanswered before.
        """
        if not force and pairing.get("access_token_saved_at", 0) > time.time() - TOKEN_REFRESH_AGE_S:
            return pairing
        if not force and time.monotonic() - self._last_refresh_attempt < TOKEN_RETRY_S:
            return pairing
        token, at = self._unanswered
        if token and token == config.token_hash(pairing.get("refresh_token")) \
                and time.monotonic() - at < TOKEN_RETRY_S:
            # Sent again now, a rotation the API took but whose answer was lost would take the last one it allows.
            return None if force else pairing
        self._last_refresh_attempt = time.monotonic()
        result = await self._await_rotation(_rotation_thread(
            pairing, self.identity.node_id, muse_api.api_root(pairing.get("api_url_v2", "")), self.sdk_token,
        ))
        if result is None:
            return None   # stopping, past the wait: the saved pair is whole
        outcome, rotated = result
        if outcome is Rotation.SAVED:
            self._unanswered = ("", float("-inf"))
            return rotated
        if outcome is Rotation.UNANSWERED:
            self._unanswered = (config.token_hash(pairing.get("refresh_token")), time.monotonic())
            return None if force else pairing
        if outcome is Rotation.REFUSED_AFTER_CUT:
            if config.hold_pairing(pairing):
                log.error("the Muse refused the device token after a token rotation was cut short; the pairing is "
                          "set aside: run `musegadget pair` to set up again")
            else:
                log.warning("paired again meanwhile: the new pairing and its state stay")
            return None
        if outcome is Rotation.REFUSED:
            forget_owner_of(pairing)
            log.error("pairing revoked; run `musegadget pair` to set up again")
            return None
        if outcome is Rotation.REPLACED:
            return None   # the loop reads the pairing there is now
        # Not used: keep using the current token while it still works.
        return None if force else pairing

    async def _await_rotation(self, rotation: concurrent.futures.Future) -> tuple[Rotation, dict | None] | None:
        """The rotation's result. Once the service stops (or what awaits this is cancelled), it waits at most
        ROTATION_STOP_WAIT_S more, then gives up on it: None (or the cancellation). The rotation saves its own pair
        either way, so stopping can't lose one that arrives in time, and never waits longer."""
        result = asyncio.wrap_future(rotation)
        stopping = asyncio.ensure_future(self._stop.wait())
        try:
            await asyncio.wait({result, stopping}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            await self._finish_rotation(result)
            raise
        finally:
            stopping.cancel()
        if not result.done():
            if not await self._finish_rotation(result):
                return None
        return result.result()

    @staticmethod
    async def _finish_rotation(result: asyncio.Future) -> bool:
        """Give a rotation under way at most ROTATION_STOP_WAIT_S to save its pair. Whether it ended."""
        if not result.done():
            log.info("stopping: waiting up to %.0f s for the token rotation under way", ROTATION_STOP_WAIT_S)
            await asyncio.wait({result}, timeout=ROTATION_STOP_WAIT_S)
        if not result.done():
            log.warning("stopped with the token rotation still under way; the saved pair is the one before it")
            return False
        return True

    # -- Local socket -----------------------------------------------------------

    async def serve_local(self, path) -> asyncio.AbstractServer:
        """Accept messages for the Muse from programs on this device.

        Each connection sends one JSON line, ``{"message": "..."}`` plus an
        optional ``"session_id"`` naming a side chat, ``"image"``
        (``{"mime_type", "data_base64", "filename"}``, see
        ``LinkSession.send_image``) and ``"wait"`` (seconds) to hold the
        connection open for the Muse's answer, and gets one JSON line back
        (with ``"reply"`` when it waited). Only root and the command
        account's group can connect.

        ``{"op": "subscribe_chat", "session_id": "..."}`` instead opens an
        NDJSON stream of ``type: ready``, ``type: chat_event`` (with ``event``)
        and terminal ``type: error`` (with ``error``) records. The session ID
        is optional. A subscription ends on client or transport disconnect.

        ``{"op": "muse_name"}`` gets ``{"ok": true, "muse_name": "..."}``: the
        name the user gave their Muse, read once per connection, or null
        until it is known.

        ``{"op": "chat_history", "limit": N}`` gets ``{"ok": true, "events":
        [...], "has_more": ...}``: the chat's last ``limit`` messages, oldest
        first, each in the shape of a subscription's ``chat_event``
        (``_local_chat_history``). ``session_id``, ``before_seq`` and
        ``after_seq`` are optional.

        ``{"op": "voice_call"}`` starts a live voice call with the Muse the
        service is connected to, on this device's microphone and speaker,
        and holds it for as long as the client stays connected
        (``_local_voice_call``). Off unless ``MUSEGADGET_LOCAL_VOICE=1`` is
        in the service's environment.

        ``{"op": "voice_note"}`` records a voice note from this device's
        microphone until the client sends ``{"action": "send"}`` or cancels,
        then sends it to the Muse the service is connected to
        (``_local_voice_note``). Off unless ``MUSEGADGET_LOCAL_VOICE_NOTE=1``
        is in the service's environment.

        ``{"op": "wake_word"}`` listens for "Hey Muse" on this device's
        microphone and sends what follows each wake as a voice note, for as
        long as the client stays connected (``_local_wake_word``). A voice
        note or call takes the microphone from it. Off unless
        ``MUSEGADGET_LOCAL_WAKE_WORD=1`` is in the service's environment.

        ``{"op": "pairing"}`` gets ``{"ok": true, "paired": ..., ...}``:
        whether this device is paired, without anything of the pairing
        (``_local_pairing``). ``{"op": "pair"}`` opens Bluetooth setup, as
        ``musegadget pair`` does, and holds it open for as long as the client
        stays connected (``_local_pair``). Off unless
        ``MUSEGADGET_LOCAL_PAIR=1`` is in the service's environment.
        """
        path.parent.mkdir(mode=0o755, parents=True, exist_ok=True)
        if path.exists():
            path.unlink()
        server = await asyncio.start_unix_server(self._handle_local, str(path),
                                                 limit=MAX_LOCAL_REQUEST)
        if os.geteuid() == 0:
            os.chown(path, 0, self.executor.account.gid)
        os.chmod(path, 0o660)
        log.info("accepting messages on %s", path)
        return server

    async def _handle_local(self, reader, writer) -> None:
        too_long = False
        try:
            try:
                line = await asyncio.wait_for(reader.readline(), 10)
            except ValueError:  # the line is over the stream limit
                too_long = True
                reply = {"ok": False,
                         "error": f"the request is over {MAX_LOCAL_REQUEST // (1024 * 1024)} MiB"}
            else:
                request = json.loads(line)
                if isinstance(request, dict) and request.get("op") == "subscribe_chat":
                    await self._local_subscribe(request, reader, writer)
                    return
                if isinstance(request, dict) and request.get("op") == "voice_call":
                    await self._local_voice_call(request, reader, writer)
                    return
                if isinstance(request, dict) and request.get("op") == "voice_note":
                    await self._local_voice_note(request, reader, writer)
                    return
                if isinstance(request, dict) and request.get("op") == "wake_word":
                    await self._local_wake_word(request, reader, writer)
                    return
                if isinstance(request, dict) and request.get("op") == "pair":
                    await self._local_pair(request, reader, writer)
                    return
                if isinstance(request, dict) and request.get("op") == "muse_name":
                    reply = self._local_muse_name()
                elif isinstance(request, dict) and request.get("op") == "chat_history":
                    reply = await self._local_chat_history(request)
                elif isinstance(request, dict) and request.get("op") == "pairing":
                    reply = await asyncio.to_thread(self._local_pairing)
                else:
                    reply = await self._local_request(line)
        except Exception as exc:
            reply = {"ok": False, "error": f"{type(exc).__name__}: {exc}"}
        writer.write(json.dumps(reply).encode() + b"\n")
        try:
            await writer.drain()
            if too_long:
                # Closing with unread input resets the connection, which can
                # lose the reply before the sender reads it.
                await _discard_line(reader)
        finally:
            writer.close()

    async def _local_subscribe(self, request, reader, writer) -> None:
        """Stream one chat on the current transport, never across reconnects."""
        tasks = []
        closing = []

        def record(value):
            writer.write(json.dumps(value).encode() + b"\n")

        async def write(value):
            record(value)
            await asyncio.wait_for(writer.drain(), LOCAL_WRITE_TIMEOUT_S)

        try:
            session_id = request.get("session_id")
            if session_id is not None and not (
                isinstance(session_id, str) and _SESSION_ID_RE.fullmatch(session_id)
            ):
                raise ValueError("session_id must be letters, digits and dashes")
            session = self._routable()
            if session is None:
                raise ConnectionError("not connected to the Muse")

            opened = asyncio.Event()
            ready_sent = asyncio.Event()

            async def forward():
                subscription = session.subscribe_chat(session_id, opened=opened)
                try:
                    async for event in subscription:
                        # Headers and the first event can arrive together. Keep
                        # the local ready record ahead of every chat event.
                        await ready_sent.wait()
                        await write({"type": "chat_event", "event": event})
                finally:
                    # Close upstream outside this task, under the bounded
                    # cleanup below: a stalled reset must not hold a failed
                    # local subscription open.
                    closing.append(asyncio.ensure_future(subscription.aclose()))
                raise ConnectionError("Muse chat subscription ended")

            async def disconnected():
                while self._current is session and not self._stop.is_set():
                    await asyncio.sleep(0.25)
                raise ConnectionError("Muse connection ended")

            ready = asyncio.create_task(opened.wait())
            tasks = [asyncio.create_task(forward()), asyncio.create_task(reader.read(1)),
                     asyncio.create_task(disconnected()), ready]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if ready in done:
                await write({"type": "ready"})
                ready_sent.set()
                done, _ = await asyncio.wait(tasks[:-1], return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        except Exception as exc:
            error = str(exc) if isinstance(exc, (ValueError, ConnectionError)) else "Muse chat subscription failed"
            try:
                await write({"type": "error", "error": error})
            except (OSError, asyncio.TimeoutError):
                pass
        finally:
            # Bounded, as in send_and_wait: a stalled transport can delay
            # closing the upstream stream, but not the local client.
            writer.close()
            for task in tasks:
                task.cancel()
                task.add_done_callback(_retrieve)
            if tasks:
                await asyncio.sleep(0)  # let cancelled forwarding start its close
            for task in closing:
                task.add_done_callback(_retrieve)
            pending = [task for task in tasks + closing if not task.done()]
            if pending:
                await asyncio.wait(pending, timeout=CLEANUP_S)

    def _start_voice_call(self, arguments: list[str]) -> subprocess.Popen:
        """Start ``musegadget voice-call`` as the service's own child: the same program and state directory, so it
        uses the pairing the service runs with and no credential leaves the service's account. Its events come on
        standard output; what it logs goes where the service's own log goes."""
        return reaper.ReapingPopen([sys.executable, "-m", "musegadget", *arguments],
                                   stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)

    async def _local_voice_call(self, request, reader, writer) -> None:
        """Hold one live voice call for a local client.

        The client needs no credentials: the call is the ``voice-call``
        command, run by the service with its own pairing. The request may
        carry ``full_duplex``, ``mic_threshold``, ``idle_timeout``,
        ``overall_timeout``, ``thread_id``, ``wake_word``,
        ``wake_sensitivity`` and ``wake_timeout``, with the command's
        meanings; anything else is refused (``voice_call_arguments``).

        The answer is an NDJSON stream: ``type: ready`` once the command has
        started, ``type: voice_event`` (with ``event``, a ``voice-call
        --events`` record) for each step of the call, then ``type: ended``
        (with ``exit_code``, the command's) or ``type: error`` (with
        ``error``). The client hangs up by closing the connection, or by
        sending anything more: it then still gets the call's last events
        and ``ended``. One call at a time; a wake-word listener gives the
        microphone up to it (``_take_from_wake_word``).
        """
        command = None
        pipe = None
        tasks = []
        mine = False

        async def write(value):
            writer.write(json.dumps(value).encode() + b"\n")
            await asyncio.wait_for(writer.drain(), LOCAL_WRITE_TIMEOUT_S)

        def release():
            """Make room for the next call, once this one's command is gone (or never started): before the client
            reads how it ended, so the call it starts right then is not taken for a second one."""
            nonlocal mine
            if mine and (command is None or command.process.returncode is not None):
                self._voice_call = mine = False

        try:
            if not config.local_voice():
                raise ValueError(f"voice calls from this socket are off; set {config.LOCAL_VOICE_ENV}=1 "
                                 "in the service's environment")
            session = self._routable()
            if session is None:
                raise ConnectionError("not connected to the Muse")
            arguments = voice_call_arguments(request, session.vm_id)
            await self._take_from_wake_word()
            if self._voice_call:
                raise ConnectionError("a voice call is already running")
            if self._voice_note:
                raise ConnectionError("the microphone is in use")
            self._voice_call = mine = True
            command = _VoiceCommand(await asyncio.to_thread(self._start_voice_call, arguments))
            output = asyncio.StreamReader(limit=MAX_VOICE_EVENT)
            pipe, _ = await asyncio.get_running_loop().connect_read_pipe(
                lambda: asyncio.StreamReaderProtocol(output), command.process.stdout)
            await write({"type": "ready"})

            async def forward():
                while True:
                    try:
                        line = await output.readline()
                    except ValueError:   # a line over the limit: not this command's events
                        raise RuntimeError("voice-call output is not its events") from None
                    if not line:
                        return
                    event = voice_event(line)
                    if event is not None:
                        await write({"type": "voice_event", "event": event})

            events = asyncio.create_task(forward())
            tasks = [events, asyncio.create_task(reader.read(1)), asyncio.create_task(self._stop.wait())]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            # Its output ended by itself: the call is over. Anything else hangs up: the client went or asked to,
            # the service is stopping, or the output couldn't be passed on.
            ended = events in done and events.exception() is None
            exit_code = await command.end(hang_up=not ended)
            await asyncio.wait_for(events, CLEANUP_S)   # the last events: the command has exited, so its output ends
            release()
            await write({"type": "ended", "exit_code": exit_code})
        except Exception as exc:
            error = str(exc) if isinstance(exc, (ValueError, ConnectionError)) else "voice call failed"
            if not isinstance(exc, (ValueError, ConnectionError, OSError, asyncio.TimeoutError)):
                log.warning("local voice call failed: %s", type(exc).__name__)
            release()
            try:
                await write({"type": "error", "error": error})
            except (OSError, asyncio.TimeoutError):
                pass
        finally:
            writer.close()
            for task in tasks:
                task.cancel()
                task.add_done_callback(_retrieve)
            try:
                if command is not None and command.process.returncode is None:
                    # Never leave a call open with nobody holding it (also when this task is cancelled: the
                    # service is ending).
                    await command.end(hang_up=True)
            finally:
                if pipe is not None:
                    pipe.close()
                if mine:
                    self._voice_call = mine = False

    def _start_voice_note(self, arguments: list[str]) -> subprocess.Popen:
        """Start ``musegadget voice-note`` as the service's own child, as ``_start_voice_call`` does a call, with a
        pipe on its standard input for the client's send or cancel."""
        return reaper.ReapingPopen([sys.executable, "-m", "musegadget", *arguments],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    async def _local_voice_note(self, request, reader, writer) -> None:
        """Record one voice note for a local client and send it, or not, as the client says.

        The client needs no credentials: the note is the ``voice-note``
        command, run by the service with its own pairing. The request may
        carry ``session_id``, ``max_seconds``, ``min_ms`` and ``wearable``,
        with the command's meanings; anything else is refused
        (``voice_note_arguments``).

        The answer is an NDJSON stream: ``type: ready`` once the command has
        started, ``type: voice_note_event`` (with ``event``, a ``voice-note
        --events`` record) for each step, then ``type: ended`` (with
        ``exit_code``, the command's) or ``type: error`` (with ``error``).
        The client sends one more line: ``{"action": "send"}`` sends the
        note, anything else cancels it, and so does closing the connection;
        it then still gets the last events and ``ended``. Once told to send,
        the command finishes the send even if the client goes. The service
        stopping cancels the note. One microphone user at a time: no note
        during a call, and no call during a note; a wake-word listener gives
        the microphone up to either (``_take_from_wake_word``).
        """
        command = None
        pipe = None
        tasks = []
        mine = False
        client_gone = False

        async def write(value):
            writer.write(json.dumps(value).encode() + b"\n")
            await asyncio.wait_for(writer.drain(), LOCAL_WRITE_TIMEOUT_S)

        def release():
            """Make room for the next microphone user, once this note's command is gone (or never started): before
            the client reads how it ended."""
            nonlocal mine
            if mine and (command is None or command.process.returncode is not None):
                self._voice_note = mine = False

        try:
            if not config.local_voice_note():
                raise ValueError(f"voice notes from this socket are off; set {config.LOCAL_VOICE_NOTE_ENV}=1 "
                                 "in the service's environment")
            session = self._routable()
            if session is None:
                raise ConnectionError("not connected to the Muse")
            arguments = voice_note_arguments(request, session.vm_id)
            await self._take_from_wake_word()
            if self._voice_call or self._voice_note:
                raise ConnectionError("the microphone is in use")
            self._voice_note = mine = True
            command = _VoiceCommand(await asyncio.to_thread(self._start_voice_note, arguments), VOICE_STOP_S)
            output = asyncio.StreamReader(limit=MAX_VOICE_EVENT)
            pipe, _ = await asyncio.get_running_loop().connect_read_pipe(
                lambda: asyncio.StreamReaderProtocol(output), command.process.stdout)
            await write({"type": "ready"})

            async def forward():
                nonlocal client_gone
                while True:
                    try:
                        line = await output.readline()
                    except ValueError:   # a line over the limit: not this command's events
                        raise RuntimeError("voice-note output is not its events") from None
                    if not line:
                        return
                    event = voice_note_event(line)
                    if event is not None and not client_gone:
                        try:
                            await write({"type": "voice_note_event", "event": event})
                        except (OSError, asyncio.TimeoutError):
                            # The client went: a note it said to send still goes, so keep reading to the end.
                            client_gone = True

            events = asyncio.create_task(forward())
            control = asyncio.create_task(reader.readline())
            stopping = asyncio.create_task(self._stop.wait())
            tasks = [events, control, stopping]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if events not in done:
                # The client's line (or its going) decides; a stopping service cancels.
                _tell_voice_note(command.process, "cancel" if stopping in done else _voice_note_word(control))
                if stopping not in done:
                    done, _ = await asyncio.wait([events, stopping], timeout=VOICE_NOTE_FINISH_S,
                                                 return_when=asyncio.FIRST_COMPLETED)
            # Its output ended by itself: the note is over. Otherwise it is stopped: the service is stopping, the
            # command took too long, or its output couldn't be read.
            ended = events in done and events.exception() is None
            exit_code = await command.end(hang_up=not ended)
            await asyncio.wait_for(events, CLEANUP_S)   # the last events: the command has exited, so its output ends
            release()
            await write({"type": "ended", "exit_code": exit_code})
        except Exception as exc:
            error = str(exc) if isinstance(exc, (ValueError, ConnectionError)) else "voice note failed"
            if not isinstance(exc, (ValueError, ConnectionError, OSError, asyncio.TimeoutError)):
                log.warning("local voice note failed: %s", type(exc).__name__)
            release()
            try:
                await write({"type": "error", "error": error})
            except (OSError, asyncio.TimeoutError):
                pass
        finally:
            writer.close()
            for task in tasks:
                task.cancel()
                task.add_done_callback(_retrieve)
            try:
                if command is not None and command.process.returncode is None:
                    # Never leave the microphone open with nobody holding it (also when this task is cancelled:
                    # the service is ending). The end of its input is cancel; the signal makes sure.
                    _tell_voice_note(command.process, "cancel")
                    await command.end(hang_up=True)
            finally:
                if command is not None and command.process.stdin is not None:
                    try:
                        command.process.stdin.close()
                    except OSError:
                        pass
                if pipe is not None:
                    pipe.close()
                if mine:
                    self._voice_note = mine = False

    async def _take_from_wake_word(self) -> None:
        """Make a wake-word listener that holds the microphone let go of it, and wait until its command has exited
        (bounded by its stop: VOICE_STOP_S, then it is killed). Its client gets ``ended`` with ``reason:
        "taken_over"``. Nothing when no listener holds the microphone."""
        if not self._wake_word or self._wake_takeover is None or self._wake_released is None:
            return
        released = self._wake_released
        self._wake_takeover.set()
        try:
            await asyncio.wait_for(released.wait(), VOICE_STOP_S + 2 * CLEANUP_S)
        except asyncio.TimeoutError:
            raise ConnectionError("the microphone is in use") from None

    def _start_wake_word(self, arguments: list[str]) -> subprocess.Popen:
        """Start ``musegadget voice-note --wake-word`` as the service's own child, as ``_start_voice_note`` does a
        note, with a pipe on its standard input: a line there stops it."""
        return reaper.ReapingPopen([sys.executable, "-m", "musegadget", *arguments],
                                   stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    async def _local_wake_word(self, request, reader, writer) -> None:
        """Listen for "Hey Muse" for a local client, and send what follows each wake as a voice note.

        The client needs no credentials: listening is the ``voice-note
        --wake-word`` command, run by the service with its own pairing; each
        note has its own connection, opened only to send it. The request may
        carry a voice note's options and ``sensitivity``,
        ``speech_timeout_ms`` and ``end_silence_ms``; anything else is
        refused (``wake_word_arguments``).

        The answer is an NDJSON stream: ``type: ready`` once the command has
        started, ``type: wake_word_event`` (with ``event``, a ``voice-note
        --wake-word --events`` record) for each step, then ``type: ended``
        (with ``exit_code``, the command's, and ``reason: "taken_over"`` when
        a voice note or call took the microphone) or ``type: error`` (with
        ``error``). The client stops listening by closing the connection or
        sending anything; a note being recorded or sent then is dropped. The
        service stopping ends it too. It starts only while nothing else holds
        the microphone, and gives it up to a voice note or call.
        """
        command = None
        pipe = None
        tasks = []
        mine = False
        takeover = asyncio.Event()
        released = asyncio.Event()

        async def write(value):
            writer.write(json.dumps(value).encode() + b"\n")
            await asyncio.wait_for(writer.drain(), LOCAL_WRITE_TIMEOUT_S)

        def release():
            """Let the next microphone user in, once this listener's command is gone (or never started)."""
            nonlocal mine
            if mine and (command is None or command.process.returncode is not None):
                self._wake_word = mine = False
                if self._wake_released is released:
                    self._wake_takeover = self._wake_released = None
                released.set()

        try:
            if not config.local_wake_word():
                raise ValueError(f"wake word from this socket is off; set {config.LOCAL_WAKE_WORD_ENV}=1 "
                                 "in the service's environment")
            session = self._routable()
            if session is None:
                raise ConnectionError("not connected to the Muse")
            arguments = wake_word_arguments(request, session.vm_id)
            if self._voice_call or self._voice_note or self._wake_word:
                raise ConnectionError("the microphone is in use")
            self._wake_word = mine = True
            self._wake_takeover, self._wake_released = takeover, released
            command = _VoiceCommand(await asyncio.to_thread(self._start_wake_word, arguments), VOICE_STOP_S)
            output = asyncio.StreamReader(limit=MAX_VOICE_EVENT)
            pipe, _ = await asyncio.get_running_loop().connect_read_pipe(
                lambda: asyncio.StreamReaderProtocol(output), command.process.stdout)
            await write({"type": "ready"})

            async def forward():
                while True:
                    try:
                        line = await output.readline()
                    except ValueError:   # a line over the limit: not this command's events
                        raise RuntimeError("voice-note output is not its events") from None
                    if not line:
                        return
                    event = wake_word_event(line)
                    if event is not None:
                        await write({"type": "wake_word_event", "event": event})

            events = asyncio.create_task(forward())
            control = asyncio.create_task(reader.readline())
            stopping = asyncio.create_task(self._stop.wait())
            taking = asyncio.create_task(takeover.wait())
            tasks = [events, control, stopping, taking]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            # Its output ended by itself: listening is over (it failed). Anything else stops it: the client went or
            # asked to, the service is stopping, a note or call takes the microphone, or the output couldn't be
            # passed on.
            ended = events in done and events.exception() is None
            taken_over = taking in done and not ended
            if not ended:
                _tell_voice_note(command.process, "stop")
            exit_code = await command.end(hang_up=not ended)
            await asyncio.wait_for(events, CLEANUP_S)   # the last events: the command has exited, so its output ends
            release()
            await write({"type": "ended", "exit_code": exit_code, **({"reason": TAKEN_OVER} if taken_over else {})})
        except (ValueError, ConnectionError, OSError, RuntimeError, asyncio.TimeoutError) as exc:
            # RuntimeError: output that is not the command's events. Anything else is a bug: _handle_local answers it.
            error = str(exc) if isinstance(exc, (ValueError, ConnectionError)) else "wake word failed"
            if isinstance(exc, RuntimeError):
                log.warning("local wake word failed: %s", type(exc).__name__)
            release()
            try:
                await write({"type": "error", "error": error})
            except (OSError, asyncio.TimeoutError):
                pass
        finally:
            writer.close()
            for task in tasks:
                task.cancel()
                task.add_done_callback(_retrieve)
            try:
                if command is not None and command.process.returncode is None:
                    # Never leave the microphone open with nobody holding it (also when this task is cancelled:
                    # the service is ending).
                    _tell_voice_note(command.process, "stop")
                    await command.end(hang_up=True)
            finally:
                if command is not None and command.process.stdin is not None:
                    try:
                        command.process.stdin.close()
                    except OSError:
                        pass
                if pipe is not None:
                    pipe.close()
                if mine:
                    self._wake_word = mine = False
                    if self._wake_released is released:
                        self._wake_takeover = self._wake_released = None
                released.set()

    def _local_pairing(self) -> dict:
        """Whether this device is paired, for a local client that cannot read the pairing: ``paired`` (a pairing
        is saved and usable), ``needs_force`` (one is saved but broken: only ``musegadget pair --force`` replaces
        it), the Bluetooth name setup shows in the Muse app, ``can_pair`` (this socket's ``pair`` is on) and
        ``pairing`` (a client holds setup open now). Also ``asleep``: there is no session now and the last one found
        the VM unreachable (suspended, say: the edge answered 502); and ``can_wake``: false once the Muse API has
        refused or has no wake for this device, so only the Muse app wakes the VM. Nothing of the pairing itself."""
        saved = config.load_json(config.PAIRING_FILE)
        usable = bool(saved) and config.pairing_problem(saved) is None
        return {"ok": True, "paired": usable, "needs_force": bool(saved) and not usable,
                "ble_name": self.identity.ble_name, "can_pair": config.local_pair(), "pairing": self._pairing,
                "asleep": self._vm_asleep and self._routable() is None, "can_wake": not self._wake_refused}

    def _start_pair(self, arguments: list[str]) -> subprocess.Popen:
        """Start ``musegadget pair`` as the service's own child: the same program and state directory, so the
        pairing it saves is the one the service then runs with. Its events come on standard output."""
        return reaper.ReapingPopen([sys.executable, "-m", "musegadget", *arguments],
                                   stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)

    async def _local_pair(self, request, reader, writer) -> None:
        """Hold Bluetooth setup open for a local client.

        The client needs no credentials and gets none: setup is the ``pair``
        command, run by the service, which saves the pairing in its own
        state directory. The request may carry ``timeout`` (seconds setup
        stays open); never ``--force``, so a paired device stays paired
        (``pair_arguments``).

        The answer is an NDJSON stream: ``type: ready`` once the command has
        started, ``type: pair_event`` (with ``event``, a ``pair --events``
        record: ``open`` with ``ble_name`` and ``timeout_s``, then ``ended``
        with ``outcome``), then ``type: ended`` (with ``exit_code``, the
        command's) or ``type: error`` (with ``error``). The client closes
        setup by closing the connection, or by sending anything more: it then
        still gets the last events and ``ended``. One setup at a time.
        """
        command = None
        pipe = None
        tasks = []
        mine = False

        async def write(value):
            writer.write(json.dumps(value).encode() + b"\n")
            await asyncio.wait_for(writer.drain(), LOCAL_WRITE_TIMEOUT_S)

        def release():
            nonlocal mine
            if mine and (command is None or command.process.returncode is not None):
                self._pairing = mine = False

        try:
            if not config.local_pair():
                raise ValueError(f"pairing from this socket is off; set {config.LOCAL_PAIR_ENV}=1 "
                                 "in the service's environment")
            arguments = pair_arguments(request)
            if self._pairing:
                raise ConnectionError("setup is already open")
            self._pairing = mine = True
            command = _VoiceCommand(await asyncio.to_thread(self._start_pair, arguments), PAIR_STOP_S)
            output = asyncio.StreamReader(limit=MAX_VOICE_EVENT)
            pipe, _ = await asyncio.get_running_loop().connect_read_pipe(
                lambda: asyncio.StreamReaderProtocol(output), command.process.stdout)
            await write({"type": "ready"})

            async def forward():
                while True:
                    try:
                        line = await output.readline()
                    except ValueError:   # a line over the limit: not this command's events
                        raise RuntimeError("pair output is not its events") from None
                    if not line:
                        return
                    event = pair_event(line)
                    if event is not None:
                        await write({"type": "pair_event", "event": event})

            events = asyncio.create_task(forward())
            tasks = [events, asyncio.create_task(reader.read(1)), asyncio.create_task(self._stop.wait())]
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            # Its output ended by itself: setup is over. Anything else closes it: the client went or asked to,
            # the service is stopping, or the output couldn't be passed on.
            ended = events in done and events.exception() is None
            exit_code = await command.end(hang_up=not ended)
            await asyncio.wait_for(events, CLEANUP_S)   # the last events: the command has exited, so its output ends
            release()
            await write({"type": "ended", "exit_code": exit_code})
        except Exception as exc:
            error = str(exc) if isinstance(exc, (ValueError, ConnectionError)) else "pairing failed"
            if not isinstance(exc, (ValueError, ConnectionError, OSError, asyncio.TimeoutError)):
                log.warning("local pairing failed: %s", type(exc).__name__)
            release()
            try:
                await write({"type": "error", "error": error})
            except (OSError, asyncio.TimeoutError):
                pass
        finally:
            writer.close()
            for task in tasks:
                task.cancel()
                task.add_done_callback(_retrieve)
            try:
                if command is not None and command.process.returncode is None:
                    # Never leave setup open with nobody holding it (also when this task is cancelled: the
                    # service is ending).
                    await command.end(hang_up=True)
            finally:
                if pipe is not None:
                    pipe.close()
                if mine:
                    self._pairing = mine = False

    def _local_muse_name(self) -> dict:
        session = self._routable()
        if session is None:
            return {"ok": False, "error": "not connected to the Muse"}
        return {"ok": True, "muse_name": session.muse_name}

    async def _local_chat_history(self, request: dict) -> dict:
        """One page of a chat's messages for a local client, from the Muse the service is connected to.

        The request carries ``limit`` (1 to MAX_HISTORY_LIMIT) and may carry ``session_id`` (a side chat; without it
        the main chat), ``before_seq`` and ``after_seq`` (``LinkSession.chat_history``). The answer keeps only user
        and assistant messages, each shaped like a subscription's chat event (``type``, ``event``, ``seq``,
        ``session_id``, ``message_id``, ``occurred_at_ms``, ``payload``), so a client reads both the same way.
        """
        unknown = sorted(set(request) - _HISTORY_OPTIONS)
        if unknown:
            return {"ok": False, "error": f"chat_history has no option {unknown[0]!r}"}
        session_id = request.get("session_id")
        if session_id is not None and not (isinstance(session_id, str) and _SESSION_ID_RE.fullmatch(session_id)):
            return {"ok": False, "error": "session_id must be letters, digits and dashes"}
        limit = request.get("limit")
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= MAX_HISTORY_LIMIT:
            return {"ok": False, "error": f"limit must be a whole number from 1 to {MAX_HISTORY_LIMIT}"}
        seqs = {}
        for key in ("before_seq", "after_seq"):
            value = request.get(key)
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                return {"ok": False, "error": f"{key} must be a whole number, 0 or more"}
            seqs[key] = value
        if len(seqs) > 1:
            return {"ok": False, "error": "give before_seq or after_seq, not both"}
        session = self._routable()
        if session is None:
            return {"ok": False, "error": "not connected to the Muse"}
        reply = await session.chat_history(session_id, limit=limit, **seqs)
        status = reply.get("status")
        response = reply.get("response")
        result = response.get("result") if isinstance(response, dict) else None
        if not reply.get("ok") or not isinstance(result, dict):
            return {"ok": False, "status": status, "error": f"Muse refused the chat history: HTTP {status}"}
        events = []
        for entry in result.get("chat_events") or ():
            event = _history_event(entry)
            if event is not None:
                events.append(event)
        return {"ok": True, "events": events, "has_more": result.get("has_more") is True}

    async def _local_request(self, line: bytes) -> dict:
        request = json.loads(line)
        message = request.get("message") if isinstance(request, dict) else None
        if not isinstance(message, str) or not message.strip():
            return {"ok": False, "error": "expected {\"message\": \"...\"}"}
        session_id = request.get("session_id")
        if session_id is not None and not (
            isinstance(session_id, str) and _SESSION_ID_RE.fullmatch(session_id)
        ):
            return {"ok": False, "error": "session_id must be letters, digits and dashes"}
        image = request.get("image")
        if image is not None:
            if not (isinstance(image, dict) and isinstance(image.get("mime_type"), str)
                    and isinstance(image.get("data_base64"), str)
                    and isinstance(image.get("filename", ""), str)):
                return {"ok": False, "error": "image must be {mime_type, data_base64, filename}"}
            try:
                image_bytes = base64.b64decode(image["data_base64"], validate=True)
            except ValueError:
                return {"ok": False, "error": "image data_base64 is not valid base64"}
            try:
                check_image(image_bytes, image["mime_type"])
            except ValueError as exc:
                return {"ok": False, "error": str(exc)}
        wait = request.get("wait")
        if wait is not None and not (
            isinstance(wait, (int, float)) and not isinstance(wait, bool) and 1 <= wait <= MAX_WAIT_S
        ):
            return {"ok": False, "error": f"wait must be 1 to {MAX_WAIT_S} seconds"}
        session = self._routable()
        if session is None:
            return {"ok": False, "error": "not connected to the Muse"}
        if image is not None:
            def deliver():
                log.info("forwarding a %d-character message and an image to the Muse", len(message))
                return session.send_image(
                    image_bytes, image["mime_type"], session_id,
                    message=message, filename=image.get("filename") or None)
        else:
            def deliver():
                log.info("forwarding a %d-character message to the Muse", len(message))
                return session.send_chat(message, session_id)

        async def send():
            # A wait for the chat or its subscription may outlast the pairing: the message goes only to the session
            # of the pairing there is when it does.
            if self._routable() is not session:
                raise ConnectionError("the pairing changed before the message went; it was not sent")
            return await deliver()
        if wait is None:
            return await send()
        return await self._send_and_wait(session, send, session_id, float(wait))

    async def _send_and_wait(self, session, send, session_id, wait_s: float) -> dict:
        """send_and_wait, after any earlier waiting request on the same chat, within ``wait_s``."""
        loop = asyncio.get_running_loop()
        started = loop.time()
        key = session_id or ""
        lock, users = self._reply_waits.get(key, (None, 0))
        lock = lock or asyncio.Lock()
        self._reply_waits[key] = (lock, users + 1)
        try:
            if not await _acquire_within(lock, wait_s):
                return {"ok": False, "error": "another request on this chat was still waiting "
                                              "for its answer; this message was not sent"}
            try:
                return await send_and_wait(session, send, session_id,
                                           wait_s - (loop.time() - started))
            finally:
                lock.release()
        finally:
            lock, users = self._reply_waits[key]
            if users == 1:
                del self._reply_waits[key]
            else:
                self._reply_waits[key] = (lock, users - 1)

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), seconds)
        except asyncio.TimeoutError:
            pass


async def send_and_wait(session: LinkSession, send, session_id: str | None,
                        wait_s: float) -> dict:
    """Send a message with ``send()`` and wait up to ``wait_s`` seconds in all for Muse's answer.

    The chat subscription opens before the message goes. As on the ESP32
    firmware, the answer is what follows the message's own ``message.user``
    event, or what names the message as its parent; a :class:`MuseTurn` picks
    the replies out of that. A side chat Muse doesn't know yet is created by
    the message, so the message goes first and the chat's replies are the answer.

    Returns ``send()``'s result, plus ``"reply"`` once Muse acknowledged the
    message: the text of its answer (blank-line separated when it sent several
    messages, "" when it finished without text), or None when no answer came,
    with ``"detail"`` saying why. ``"partial"`` is true when the wait ran out
    while Muse was still answering. A send Muse didn't acknowledge in time
    returns ``"sent": "unknown"``.
    """
    loop = asyncio.get_running_loop()
    deadline = loop.time() + wait_s
    reader = _ReplyReader(MuseTurn(session_id))
    opened = asyncio.Event()

    def follow() -> asyncio.Future:
        return asyncio.ensure_future(_follow(session, session_id, opened, reader))

    follower, sending = follow(), None
    try:
        await _wait_for_event(opened, follower, deadline - loop.time())
        fresh = False
        if not opened.is_set():
            failure = None if not follower.done() or follower.cancelled() else follower.exception()
            if session_id and isinstance(failure, HttpStreamError) and failure.status == 404:
                fresh = True  # Muse doesn't know this side chat; the message creates it
            else:
                why = _stream_problem(follower) if follower.done() else "it did not open in time"
                return {"ok": False,
                        "error": f"could not follow Muse's replies ({why}); the message was not sent"}
        sending = asyncio.ensure_future(send())
        await asyncio.wait({sending}, timeout=max(deadline - loop.time(), 0.0))
        if not sending.done():
            return {"ok": False, "sent": "unknown",
                    "error": f"Muse did not acknowledge the message within {wait_s:g} seconds"}
        result = sending.result()
        if not result.get("ok"):
            return result
        try:
            reader.acknowledge(acknowledgement(result), fresh=fresh)
        except ValueError as exc:
            return {**result, "reply": None, "detail": str(exc)}
        if fresh:
            follower = follow()
        turn = reader.turn
        while True:
            now = time.monotonic()
            # A blank answer waits for settled(), which leaves time for late text.
            if turn.settled(now) or (_reply_text(turn) and turn.complete(now)):
                return {**result, "reply": _reply_text(turn)}
            remaining = deadline - loop.time()
            if follower.done() or remaining <= 0:
                detail = (_stream_problem(follower) if follower.done()
                          else f"no answer within {wait_s:g} seconds")
                text = _reply_text(turn)
                if text:
                    return {**result, "reply": text, "partial": True, "detail": detail}
                return {**result, "reply": None, "detail": detail}
            reader.changed.clear()
            await _wait_for_event(reader.changed, follower, min(remaining, REPLY_POLL_S))
    finally:
        # Bounded, so a stalled transport can't hold the caller or the chat's queue.
        tasks = {task for task in (follower, sending) if task is not None and not task.done()}
        for task in tasks:
            task.cancel()
            task.add_done_callback(_retrieve)
        if tasks:
            await asyncio.wait(tasks, timeout=CLEANUP_S)


async def _follow(session: LinkSession, session_id: str | None, opened: asyncio.Event,
                  reader: _ReplyReader) -> None:
    async for event in session.subscribe_chat(session_id, opened=opened):
        reader.take(event)


class _ReplyReader:
    """Passes MuseTurn the events that follow one request's own message.

    Events repeating an earlier ``seq`` are dropped. Message rows
    (``message.user``, ``message.assistant``) are numbered apart from the
    live status and delta events, so each kind keeps its own order. Until
    Muse acknowledges the message, events wait here (bounded). Then a
    ``message.user`` event for the acknowledged message opens the answer,
    and one for any other message on the chat closes it again; events of a
    reply already taken, and events naming the message or a taken reply as
    their parent, always count.
    """

    def __init__(self, turn: MuseTurn) -> None:
        self.turn = turn
        self.changed = asyncio.Event()
        self.user_ids: set[str] | None = None
        self.after_note = False
        self.last_seq = 0
        self.last_row_seq = 0
        self.held: list[dict] = []
        self.held_text = 0

    def take(self, event: dict) -> None:
        seq = event.get("seq")
        if isinstance(seq, int) and not isinstance(seq, bool):
            # Message rows carry the chat's own sequence, which can be lower
            # than that of live status/delta events already received here.
            # Comparing the two drops our own message and never opens the answer.
            if event.get("event") in ("message.user", "message.assistant"):
                if seq <= self.last_row_seq:
                    return
                self.last_row_seq = seq
            else:
                if seq <= self.last_seq:
                    return
                self.last_seq = seq
        if self.user_ids is None:
            if len(self.held) >= MAX_HELD_EVENTS:
                raise ValueError("too many chat events before Muse acknowledged the message")
            self.held_text += _text_bytes(event)
            if self.held_text > MAX_HELD_TEXT_BYTES:
                raise ValueError("more than 64 KiB of chat text before Muse acknowledged the message")
            self.held.append(event)
            return
        self._route(event)
        self.changed.set()

    def acknowledge(self, response: dict, *, fresh: bool) -> None:
        self.turn.acknowledge(response)
        self.user_ids = _acknowledged_message_ids(response)
        self.after_note = fresh
        held, self.held = self.held, []
        for event in held:
            self._route(event)
        self.changed.set()

    def _route(self, event: dict) -> None:
        payload = event.get("payload")
        if event.get("type") != "event" or not isinstance(payload, dict):
            return
        chat = payload.get("session_id") or event.get("session_id")
        if chat and self.turn.session_id and chat != self.turn.session_id:
            return  # another chat's events neither open nor close this answer
        message_id = payload.get("message_id") or event.get("message_id") or payload.get("id")
        message_id = message_id if isinstance(message_id, str) else None
        if event.get("event") == "message.user":
            self.after_note = message_id in self.user_ids
            return
        parent = payload.get("reply_to_message_id") or payload.get("parent_message_id")
        parent = parent if isinstance(parent, str) else None
        # A reply taken is one message whichever form names it (the canonical rows' "assistant-msg-" prefix or not).
        if (self.after_note or parent in self.user_ids or self.turn._reply_key(message_id) is not None
                or self.turn._reply_key(parent) is not None):
            self.turn.feed(event)


def _text_bytes(event: dict) -> int:
    payload = event.get("payload")
    if not isinstance(payload, dict):
        return 0
    return sum(len(payload[key].encode("utf-8", errors="surrogatepass")) for key in
               ("text", "display_text", "content", "transcript")
               if isinstance(payload.get(key), str))


def _retrieve(task: asyncio.Future) -> None:
    if not task.cancelled():
        task.exception()


def _reply_text(turn: MuseTurn) -> str:
    return "\n\n".join(reply.text.strip() for reply in turn.replies.values() if reply.text.strip())


def _stream_problem(follower: asyncio.Future) -> str:
    """Why the reply stream ended, without text a server could have put there."""
    exc = None if follower.cancelled() else follower.exception()
    if exc is None:
        return "Muse closed the reply stream"
    if isinstance(exc, HttpStreamError):
        return f"HTTP {exc.status}"
    if isinstance(exc, ValueError):  # the size bounds in MuseTurn and subscribe_chat
        return str(exc)
    return f"the reply stream failed ({type(exc).__name__})"


async def _wait_for_event(event: asyncio.Event, task: asyncio.Future, timeout: float) -> None:
    """Wait until ``event`` is set, ``task`` ends or ``timeout`` passes."""
    if event.is_set() or task.done() or timeout <= 0:
        return
    waiter = asyncio.ensure_future(event.wait())
    try:
        await asyncio.wait({waiter, task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
    finally:
        waiter.cancel()


async def _acquire_within(lock: asyncio.Lock, timeout: float) -> bool:
    """Acquire ``lock`` within ``timeout`` seconds; a lock acquired just as time ran out is kept."""
    acquire = asyncio.ensure_future(lock.acquire())
    try:
        await asyncio.wait({acquire}, timeout=max(timeout, 0.0))
    except BaseException:
        if acquire.done() and not acquire.cancelled():
            lock.release()
        else:
            acquire.cancel()
        raise
    if not acquire.done():
        acquire.cancel()  # a cancelled acquire never holds the lock
        return False
    return True


async def _discard_line(reader, timeout_s: float = 10) -> None:
    async def discard():
        while True:
            data = await reader.read(64 * 1024)
            if not data or b"\n" in data:
                return

    try:
        await asyncio.wait_for(discard(), timeout_s)
    except asyncio.TimeoutError:
        pass


def run_service(identity: Identity, executor: Executor, sdk_token: str | None = None,
                make_service=Service) -> None:
    """Serve until a signal stops it, with the local socket, orphans reaped as PID 1 and a crash noted for the next
    run to report. ``make_service`` builds the service from these arguments (a Service subclass, say)."""
    async def main() -> None:
        service = make_service(identity=identity, executor=executor, sdk_token=sdk_token)
        loop = asyncio.get_running_loop()
        for signum in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(signum, service.stop)
        server = await service.serve_local(config.socket_path())
        try:
            await service.run()
        finally:
            server.close()

    reaper.start_child_reaper()
    with error_report.watch_run(__version__):
        asyncio.run(main())


def _history_event(entry) -> dict | None:
    """A history entry as a subscription's chat event, or None when it is not a user or assistant message."""
    if not isinstance(entry, dict) or entry.get("event_name") not in _HISTORY_EVENTS:
        return None
    payload = entry.get("payload")
    if not isinstance(payload, dict):
        return None
    seq = payload.get("seq", payload.get("chat_event_seq"))
    event = {"type": "event", "event": entry["event_name"], "payload": payload}
    if isinstance(seq, int) and not isinstance(seq, bool):
        event["seq"] = seq
    for key, value in (("session_id", payload.get("session_id")),
                       ("message_id", entry.get("message_id", payload.get("message_id"))),
                       ("occurred_at_ms", entry.get("occurred_at_ms"))):
        if value is not None:
            event[key] = value
    return event
