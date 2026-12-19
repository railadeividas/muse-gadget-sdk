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

"""The local socket's ``voice_call``: the service runs ``voice-call`` for a client that holds no credentials.

The command here is a stand-in script: no audio device, network or pairing.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys

import pytest

from musegadget import config, service as service_module
from musegadget.service import voice_call_arguments, voice_event

from test_service import FakeSession, ask, run_with_socket

# Stands in for `musegadget voice-call --events`: says it connected, then does what its first argument names.
FAKE_COMMAND = r"""
import json, signal, sys, time

def say(**event):
    print(json.dumps(event), flush=True)

mode = sys.argv[1]
say(event="connected")
if mode == "ends":
    say(event="ended", reason="remote_stop", listening=False)
    sys.exit(0)
if mode == "noisy":
    print("a line that is not JSON")
    print(json.dumps(["not", "an", "object"]))
    print(json.dumps({"event": "made_up"}))
    print(json.dumps({"event": ["failed"]}))
    say(event="failed", reason="error", error_type="OSError", detail="synthetic detail", listening=3)
    sys.exit(1)
if mode == "long":
    print("x" * 5000, flush=True)
    time.sleep(60)
if mode == "deaf":
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    say(event="listening")
try:
    time.sleep(60)
except KeyboardInterrupt:
    say(event="stopped")
    sys.exit(130)
"""


class Session(FakeSession):
    vm_id = "vm-of-the-service"


def with_voice(monkeypatch, check, mode="waits") -> list:
    """Run ``check(service, path)`` with local voice on, a connected session and the stand-in command. Returns the
    arguments of each call the service started."""
    monkeypatch.setenv(config.LOCAL_VOICE_ENV, "1")
    started = []

    async def scenario(service, path):
        service._current = Session()

        def start(arguments):
            started.append(arguments)
            return subprocess.Popen([sys.executable, "-c", FAKE_COMMAND, mode],
                                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)

        service._start_voice_call = start
        await check(service, path)

    run_with_socket(scenario)
    return started


async def call(path, **options):
    reader, writer = await asyncio.open_unix_connection(str(path))
    writer.write(json.dumps({"op": "voice_call", **options}).encode() + b"\n")
    await writer.drain()
    return reader, writer


async def record(reader) -> dict:
    return json.loads(await asyncio.wait_for(reader.readline(), 10))


async def records(reader) -> list:
    """Every record up to the end of the stream."""
    found = []
    while True:
        line = await asyncio.wait_for(reader.readline(), 10)
        if not line:
            return found
        found.append(json.loads(line))


def test_voice_calls_are_off_unless_the_service_was_told(monkeypatch):
    monkeypatch.delenv(config.LOCAL_VOICE_ENV, raising=False)

    async def check(service, path):
        service._current = Session()
        service._start_voice_call = lambda arguments: pytest.fail("no call may start")
        reply = await ask(path, b'{"op": "voice_call"}\n')
        assert reply["type"] == "error" and config.LOCAL_VOICE_ENV in reply["error"]

    run_with_socket(check)


def test_a_voice_call_needs_the_service_connected(monkeypatch):
    monkeypatch.setenv(config.LOCAL_VOICE_ENV, "1")

    async def check(service, path):
        service._start_voice_call = lambda arguments: pytest.fail("no call may start")
        assert await ask(path, b'{"op": "voice_call"}\n') == {"type": "error", "error": "not connected to the Muse"}

    run_with_socket(check)


def test_a_call_passes_on_its_events_and_exit_status(monkeypatch):
    async def check(service, path):
        reader, writer = await call(path, idle_timeout=20, full_duplex=True)
        assert await records(reader) == [
            {"type": "ready"},
            {"type": "voice_event", "event": {"event": "connected"}},
            {"type": "voice_event", "event": {"event": "ended", "reason": "remote_stop", "listening": False}},
            {"type": "ended", "exit_code": 0},
        ]
        writer.close()
        assert not service._voice_call

    started = with_voice(monkeypatch, check, "ends")
    # The service's own VM, and only the options the request may choose.
    assert started == [["voice-call", "--live", "--events", "--vm-id=vm-of-the-service", "--full-duplex",
                        "--idle-timeout=20"]]


def test_only_the_commands_events_reach_the_client(monkeypatch):
    async def check(service, path):
        reader, writer = await call(path)
        assert await records(reader) == [
            {"type": "ready"},
            {"type": "voice_event", "event": {"event": "connected"}},
            # Known fields only, and only as words and flags.
            {"type": "voice_event", "event": {"event": "failed", "reason": "error", "error_type": "OSError"}},
            {"type": "ended", "exit_code": 1},
        ]
        writer.close()

    with_voice(monkeypatch, check, "noisy")


def test_closing_the_connection_hangs_up(monkeypatch):
    async def check(service, path):
        reader, writer = await call(path)
        assert await record(reader) == {"type": "ready"}
        assert (await record(reader))["event"] == {"event": "connected"}
        writer.close()
        for _ in range(200):
            if not service._voice_call:
                break
            await asyncio.sleep(0.05)
        assert not service._voice_call
        assert process[0].returncode == 130   # it was asked to stop, not killed

    process = []

    def keep(popen):
        process.append(popen)
        return popen

    monkeypatch.setenv(config.LOCAL_VOICE_ENV, "1")

    async def scenario(service, path):
        service._current = Session()
        service._start_voice_call = lambda arguments: keep(subprocess.Popen(
            [sys.executable, "-c", FAKE_COMMAND, "waits"], stdin=subprocess.DEVNULL, stdout=subprocess.PIPE))
        await check(service, path)

    run_with_socket(scenario)


def test_a_client_that_asks_to_stop_still_gets_the_end_of_the_call(monkeypatch):
    async def check(service, path):
        reader, writer = await call(path)
        assert await record(reader) == {"type": "ready"}
        assert (await record(reader))["event"] == {"event": "connected"}
        writer.write(b"\n")
        await writer.drain()
        assert await records(reader) == [
            {"type": "voice_event", "event": {"event": "stopped"}},
            {"type": "ended", "exit_code": 130},
        ]
        writer.close()

    with_voice(monkeypatch, check)


def test_one_call_at_a_time(monkeypatch):
    async def check(service, path):
        reader, writer = await call(path)
        assert await record(reader) == {"type": "ready"}
        assert (await record(reader))["event"] == {"event": "connected"}
        assert await ask(path, b'{"op": "voice_call"}\n') == {
            "type": "error", "error": "a voice call is already running"}
        writer.write(b"\n")
        await writer.drain()
        assert (await records(reader))[-1] == {"type": "ended", "exit_code": 130}
        writer.close()
        # The next one starts once the first has ended.
        reader, writer = await call(path)
        assert await record(reader) == {"type": "ready"}
        assert (await record(reader))["event"] == {"event": "connected"}
        writer.write(b"\n")
        await writer.drain()
        assert (await records(reader))[-1] == {"type": "ended", "exit_code": 130}
        writer.close()

    assert len(with_voice(monkeypatch, check)) == 2


def test_a_command_that_ignores_the_hang_up_is_killed(monkeypatch):
    monkeypatch.setattr(service_module, "VOICE_STOP_S", 0.3)

    async def check(service, path):
        reader, writer = await call(path)
        assert await record(reader) == {"type": "ready"}
        assert (await record(reader))["event"] == {"event": "connected"}
        assert (await record(reader))["event"] == {"event": "listening"}   # it ignores SIGINT from here on
        writer.write(b"\n")
        await writer.drain()
        assert await records(reader) == [{"type": "ended", "exit_code": -9}]
        writer.close()
        assert not service._voice_call

    with_voice(monkeypatch, check, "deaf")


def test_output_that_is_not_events_ends_the_call(monkeypatch):
    async def check(service, path):
        reader, writer = await call(path)
        found = await records(reader)
        assert found[0] == {"type": "ready"} and found[-1] == {"type": "error", "error": "voice call failed"}
        writer.close()
        for _ in range(200):
            if not service._voice_call:
                break
            await asyncio.sleep(0.05)
        assert not service._voice_call

    with_voice(monkeypatch, check, "long")


def test_a_stopping_service_hangs_up(monkeypatch):
    async def check(service, path):
        reader, writer = await call(path)
        assert await record(reader) == {"type": "ready"}
        assert (await record(reader))["event"] == {"event": "connected"}
        service.stop()
        assert await records(reader) == [
            {"type": "voice_event", "event": {"event": "stopped"}},
            {"type": "ended", "exit_code": 130},
        ]
        writer.close()

    with_voice(monkeypatch, check)


def test_a_command_that_cannot_start_is_an_error(monkeypatch):
    monkeypatch.setenv(config.LOCAL_VOICE_ENV, "1")

    async def check(service, path):
        service._current = Session()

        def start(arguments):
            raise FileNotFoundError("/synthetic/path/that/must/not/be/sent")

        service._start_voice_call = start
        assert await ask(path, b'{"op": "voice_call"}\n') == {"type": "error", "error": "voice call failed"}
        assert not service._voice_call

    run_with_socket(check)


def test_a_bad_option_is_refused_before_anything_starts(monkeypatch):
    async def check(service, path):
        reply = await ask(path, b'{"op": "voice_call", "video_player": "sh -c id"}\n')
        assert reply == {"type": "error", "error": "voice_call has no option 'video_player'"}

    assert with_voice(monkeypatch, check) == []


def test_arguments_carry_every_option_a_request_may_choose():
    assert voice_call_arguments({"op": "voice_call"}, "vm-1") == [
        "voice-call", "--live", "--events", "--vm-id=vm-1"]
    assert voice_call_arguments({
        "op": "voice_call", "full_duplex": True, "mic_threshold": 500, "idle_timeout": 30, "overall_timeout": 120.5,
        "thread_id": "thread_1:a.b-c", "wake_word": True, "wake_sensitivity": "high", "wake_timeout": 600,
    }, "vm-1") == [
        "voice-call", "--live", "--events", "--vm-id=vm-1", "--full-duplex", "--wake-word", "--mic-threshold=500",
        "--idle-timeout=30", "--overall-timeout=120.5", "--wake-timeout=600", "--wake-sensitivity=high",
        "--thread-id=thread_1:a.b-c",
    ]
    # What the command would take as off or default is left out.
    assert voice_call_arguments({"full_duplex": False, "wake_word": False, "mic_threshold": 0,
                                 "wake_sensitivity": "default", "idle_timeout": None, "thread_id": None},
                                "vm-1") == ["voice-call", "--live", "--events", "--vm-id=vm-1"]
    # A VM id is one value whatever it looks like.
    assert voice_call_arguments({}, "--video-player")[-1] == "--vm-id=--video-player"


@pytest.mark.parametrize("request_, error", [
    # What would run, read or write something, or name another VM or app, is not a request's to choose.
    ({"wake_model": "/tmp/model.pte"}, "no option 'wake_model'"),
    ({"video_player": "sh -c id"}, "no option 'video_player'"),
    ({"video_out": "/etc/passwd"}, "no option 'video_out'"),
    ({"out_wav": "/etc/passwd"}, "no option 'out_wav'"),
    ({"in_wav": "/etc/shadow"}, "no option 'in_wav'"),
    ({"app_id": "1"}, "no option 'app_id'"),
    ({"vm_id": "other"}, "no option 'vm_id'"),
    ({"events": False}, "no option 'events'"),
    ({"full_duplex": 1}, "full_duplex must be true or false"),
    ({"wake_word": "yes"}, "wake_word must be true or false"),
    ({"mic_threshold": -1}, "mic_threshold"),
    ({"mic_threshold": 32768}, "mic_threshold"),
    ({"mic_threshold": 1.5}, "mic_threshold"),
    ({"mic_threshold": True}, "mic_threshold"),
    ({"mic_threshold": "500"}, "mic_threshold"),
    ({"idle_timeout": 0}, "idle_timeout"),
    ({"idle_timeout": -5}, "idle_timeout"),
    ({"idle_timeout": "30"}, "idle_timeout"),
    ({"idle_timeout": True}, "idle_timeout"),
    ({"overall_timeout": float("nan")}, "overall_timeout"),
    ({"overall_timeout": float("inf")}, "overall_timeout"),
    ({"overall_timeout": 24 * 3600 + 1}, "overall_timeout"),
    ({"wake_word": True, "wake_timeout": [1]}, "wake_timeout"),
    ({"wake_word": True, "wake_sensitivity": "loud"}, "wake_sensitivity must be"),
    ({"wake_word": True, "wake_sensitivity": ["low"]}, "wake_sensitivity must be"),
    ({"wake_sensitivity": "low"}, "need wake_word"),
    ({"wake_timeout": 5}, "need wake_word"),
    ({"thread_id": "--video-player=sh"}, "thread_id"),
    ({"thread_id": "a b"}, "thread_id"),
    ({"thread_id": ""}, "thread_id"),
    ({"thread_id": "x" * 129}, "thread_id"),
    ({"thread_id": 7}, "thread_id"),
])
def test_arguments_refuse(request_, error):
    with pytest.raises(ValueError, match=error):
        voice_call_arguments({"op": "voice_call", **request_}, "vm-1")


def test_voice_event_keeps_only_what_the_command_defines():
    assert voice_event(b'{"event": "connected"}\n') == {"event": "connected"}
    assert voice_event(b'{"event": "ended", "reason": "idle_timeout", "listening": true}\n') == {
        "event": "ended", "reason": "idle_timeout", "listening": True}
    assert voice_event(b'{"event": "failed", "reason": "error", "error_type": "OSError", "more": "x"}\n') == {
        "event": "failed", "reason": "error", "error_type": "OSError"}
    assert voice_event(b'{"event": "ended", "reason": {"nested": 1}, "listening": 2}\n') == {"event": "ended"}
    for other in (b"", b"\n", b"text\n", b"[1]\n", b'"connected"\n', b'{"event": "other"}\n',
                  b'{"event": ["connected"]}\n', b'{"type": "connected"}\n', b"\xff\xfe\n"):
        assert voice_event(other) is None


def test_the_service_starts_the_packages_own_command(monkeypatch):
    started = []
    monkeypatch.setattr(service_module.reaper, "ReapingPopen", lambda *args, **options: started.append(
        (args, options)))
    service_module.Service._start_voice_call(None, ["voice-call", "--live"])
    assert started == [(([sys.executable, "-m", "musegadget", "voice-call", "--live"],),
                        {"stdin": subprocess.DEVNULL, "stdout": subprocess.PIPE})]
