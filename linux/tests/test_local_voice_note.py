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

"""The local socket's ``voice_note``: the service runs ``voice-note`` for a client that holds no credentials.

The command here is a stand-in script: no audio device, network or pairing.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys
from pathlib import Path

import pytest

from musegadget import config, service as service_module
from musegadget.service import voice_note_arguments, voice_note_event

from test_local_voice import Session, record, records
from test_service import ask, run_with_socket

# Stands in for `musegadget voice-note --events`: records, then does what its standard input says (or, in the
# modes its first argument names, something else). It writes the control line it read to the file its second
# argument names.
FAKE_COMMAND = r"""
import json, signal, sys, time

def say(**event):
    print(json.dumps(event), flush=True)

mode, heard = sys.argv[1], sys.argv[2]
say(event="recording")
say(event="connected")
if mode == "full":   # reached --max-seconds: sends by itself
    say(event="sending", seconds=1.5)
    say(event="sent", message_id="msg-1")
    sys.exit(0)
if mode == "noisy":
    print("a line that is not JSON")
    print(json.dumps({"event": "made_up"}))
    say(event="sending", seconds=float("nan"))
    say(event="sent", message_id="two words", detail="synthetic detail")
    say(event="failed", reason="error", error_type="OSError", detail="synthetic detail")
    sys.exit(1)
if mode == "long":
    print("x" * 5000, flush=True)
    time.sleep(60)
if mode == "deaf":
    signal.signal(signal.SIGINT, signal.SIG_IGN)
try:
    line = sys.stdin.readline()
    rest = sys.stdin.read()   # the service closes standard input after the line
except KeyboardInterrupt:
    line, rest = "SIGINT", ""
with open(heard, "w") as f:
    f.write(json.dumps([line, rest]))
if mode == "deaf":
    time.sleep(60)
if line == "send\n":
    say(event="sending", seconds=1.5)
    if mode == "slow":
        time.sleep(0.5)
    say(event="sent", message_id="msg-1")
else:
    say(event="cancelled")
sys.exit(0)
"""


def with_note(monkeypatch, tmp_path, check, mode="waits") -> list:
    """Run ``check(service, path, heard)`` with local voice notes on, a connected session and the stand-in
    command; ``heard()`` is what the command read on standard input. Returns each note's arguments and process."""
    monkeypatch.setenv(config.LOCAL_VOICE_NOTE_ENV, "1")
    heard_file = tmp_path / "heard.json"
    started = []

    def heard():
        return json.loads(heard_file.read_text())

    async def scenario(service, path):
        service._current = Session()

        def start(arguments):
            process = subprocess.Popen([sys.executable, "-c", FAKE_COMMAND, mode, str(heard_file)],
                                       stdin=subprocess.PIPE, stdout=subprocess.PIPE)
            started.append((arguments, process))
            return process

        service._start_voice_note = start
        await check(service, path, heard)

    run_with_socket(scenario)
    return started


async def start_note(path, **options):
    reader, writer = await asyncio.open_unix_connection(str(path))
    writer.write(json.dumps({"op": "voice_note", **options}).encode() + b"\n")
    await writer.drain()
    assert await record(reader) == {"type": "ready"}
    assert await record(reader) == {"type": "voice_note_event", "event": {"event": "recording"}}
    assert await record(reader) == {"type": "voice_note_event", "event": {"event": "connected"}}
    return reader, writer


async def released(service):
    for _ in range(200):
        if not service._voice_note:
            return
        await asyncio.sleep(0.05)
    pytest.fail("the voice note was never released")


def note_event(event, **fields):
    return {"type": "voice_note_event", "event": {"event": event, **fields}}


def test_voice_notes_are_off_unless_the_service_was_told(monkeypatch):
    monkeypatch.delenv(config.LOCAL_VOICE_NOTE_ENV, raising=False)

    async def check(service, path):
        service._current = Session()
        service._start_voice_note = lambda arguments: pytest.fail("no note may start")
        assert await ask(path, b'{"op": "voice_note"}\n') == {
            "type": "error", "error": "voice notes from this socket are off; set MUSEGADGET_LOCAL_VOICE_NOTE=1 "
                                      "in the service's environment"}

    run_with_socket(check)


def test_local_voice_does_not_turn_voice_notes_on(monkeypatch):
    monkeypatch.delenv(config.LOCAL_VOICE_NOTE_ENV, raising=False)
    monkeypatch.setenv(config.LOCAL_VOICE_ENV, "1")

    async def check(service, path):
        service._current = Session()
        service._start_voice_note = lambda arguments: pytest.fail("no note may start")
        assert config.LOCAL_VOICE_NOTE_ENV in (await ask(path, b'{"op": "voice_note"}\n'))["error"]

    run_with_socket(check)


def test_a_voice_note_needs_the_service_connected(monkeypatch):
    monkeypatch.setenv(config.LOCAL_VOICE_NOTE_ENV, "1")

    async def check(service, path):
        service._start_voice_note = lambda arguments: pytest.fail("no note may start")
        assert await ask(path, b'{"op": "voice_note"}\n') == {"type": "error", "error": "not connected to the Muse"}

    run_with_socket(check)


def test_send_goes_to_the_command_and_the_note_is_sent(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reader, writer = await start_note(path, session_id="side-1", max_seconds=20, min_ms=300, wearable=True)
        writer.write(b'{"action": "send"}\n')
        await writer.drain()
        assert await records(reader) == [
            note_event("sending", seconds=1.5),
            note_event("sent", message_id="msg-1"),
            {"type": "ended", "exit_code": 0},
        ]
        writer.close()
        assert not service._voice_note
        assert heard() == ["send\n", ""]   # the line, then the end of its input

    [(arguments, _)] = with_note(monkeypatch, tmp_path, check)
    # The service's own VM, and only the options the request may choose.
    assert arguments == ["voice-note", "--live", "--events", "--vm-id=vm-of-the-service", "--session-id=side-1",
                         "--max-seconds=20", "--min-ms=300", "--wearable"]


@pytest.mark.parametrize("line", [b'{"action": "cancel"}\n', b'{"action": "SEND"}\n', b'{"action": ["send"]}\n',
                                  b"send\n", b"[1]\n", b"\xff\n", b"\n"])
def test_cancel_or_anything_else_cancels(monkeypatch, tmp_path, line):
    async def check(service, path, heard):
        reader, writer = await start_note(path)
        writer.write(line)
        await writer.drain()
        assert await records(reader) == [note_event("cancelled"), {"type": "ended", "exit_code": 0}]
        writer.close()
        assert heard() == ["cancel\n", ""]

    with_note(monkeypatch, tmp_path, check)


def test_closing_the_connection_cancels(monkeypatch, tmp_path):
    async def check(service, path, heard):
        _, writer = await start_note(path)
        writer.close()
        await released(service)
        assert heard() == ["cancel\n", ""]

    [(_, process)] = with_note(monkeypatch, tmp_path, check)
    assert process.returncode == 0   # it cancelled, it was not killed


def test_a_note_told_to_send_is_sent_even_if_the_client_goes(monkeypatch, tmp_path):
    async def check(service, path, heard):
        _, writer = await start_note(path)
        writer.write(b'{"action": "send"}\n')
        await writer.drain()
        writer.close()
        await released(service)
        assert heard() == ["send\n", ""]

    [(_, process)] = with_note(monkeypatch, tmp_path, check, "slow")
    assert process.returncode == 0


def test_a_note_that_reaches_its_limit_ends_by_itself(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reader, writer = await start_note(path)
        assert await records(reader) == [
            note_event("sending", seconds=1.5),
            note_event("sent", message_id="msg-1"),
            {"type": "ended", "exit_code": 0},
        ]
        writer.close()
        assert not service._voice_note

    with_note(monkeypatch, tmp_path, check, "full")


def test_only_the_commands_events_reach_the_client(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reader, writer = await start_note(path)
        assert await records(reader) == [
            # Known fields only: no length that is not one, no message id that is not an id, no detail.
            note_event("sending"),
            note_event("sent"),
            note_event("failed", reason="error", error_type="OSError"),
            {"type": "ended", "exit_code": 1},
        ]
        writer.close()

    with_note(monkeypatch, tmp_path, check, "noisy")


def test_a_stopping_service_cancels_the_note(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reader, writer = await start_note(path)
        service.stop()
        found = await records(reader)
        assert found[-1]["type"] == "ended"   # told to cancel, and signalled to make sure
        writer.close()
        assert not service._voice_note

    with_note(monkeypatch, tmp_path, check)


def test_a_command_that_does_not_finish_is_killed(monkeypatch, tmp_path):
    monkeypatch.setattr(service_module, "VOICE_NOTE_FINISH_S", 0.3)
    monkeypatch.setattr(service_module, "VOICE_STOP_S", 0.3)

    async def check(service, path, heard):
        reader, writer = await start_note(path)
        writer.write(b'{"action": "send"}\n')
        await writer.drain()
        assert await records(reader) == [{"type": "ended", "exit_code": -9}]
        writer.close()
        assert not service._voice_note

    with_note(monkeypatch, tmp_path, check, "deaf")


def test_one_microphone_user_at_a_time(monkeypatch, tmp_path):
    monkeypatch.setenv(config.LOCAL_VOICE_ENV, "1")

    async def check(service, path, heard):
        service._start_voice_call = lambda arguments: pytest.fail("no call may start")
        reader, writer = await start_note(path)
        assert await ask(path, b'{"op": "voice_note"}\n') == {"type": "error", "error": "the microphone is in use"}
        assert await ask(path, b'{"op": "voice_call"}\n') == {"type": "error", "error": "the microphone is in use"}
        writer.write(b'{"action": "cancel"}\n')
        await writer.drain()
        assert (await records(reader))[-1] == {"type": "ended", "exit_code": 0}
        writer.close()
        # The next one starts once the first has ended.
        reader, writer = await start_note(path)
        writer.write(b'{"action": "cancel"}\n')
        await writer.drain()
        assert (await records(reader))[-1] == {"type": "ended", "exit_code": 0}
        writer.close()

    assert len(with_note(monkeypatch, tmp_path, check)) == 2


def test_no_voice_note_during_a_voice_call(monkeypatch, tmp_path):
    async def check(service, path, heard):
        service._voice_call = True   # a local client's call holds the microphone
        assert await ask(path, b'{"op": "voice_note"}\n') == {"type": "error", "error": "the microphone is in use"}
        service._voice_call = False

    assert with_note(monkeypatch, tmp_path, check) == []


def test_output_that_is_not_events_ends_the_note(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reader, writer = await asyncio.open_unix_connection(str(path))
        writer.write(b'{"op": "voice_note"}\n')
        await writer.drain()
        found = await records(reader)
        assert found[0] == {"type": "ready"} and found[-1] == {"type": "error", "error": "voice note failed"}
        writer.close()
        await released(service)

    with_note(monkeypatch, tmp_path, check, "long")


def test_a_command_that_cannot_start_is_an_error(monkeypatch):
    monkeypatch.setenv(config.LOCAL_VOICE_NOTE_ENV, "1")

    async def check(service, path):
        service._current = Session()

        def start(arguments):
            raise FileNotFoundError("/synthetic/path/that/must/not/be/sent")

        service._start_voice_note = start
        assert await ask(path, b'{"op": "voice_note"}\n') == {"type": "error", "error": "voice note failed"}
        assert not service._voice_note

    run_with_socket(check)


def test_a_bad_option_is_refused_before_anything_starts(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reply = await ask(path, b'{"op": "voice_note", "vm_id": "other"}\n')
        assert reply == {"type": "error", "error": "voice_note has no option 'vm_id'"}

    assert with_note(monkeypatch, tmp_path, check) == []


def test_arguments_carry_every_option_a_request_may_choose():
    assert voice_note_arguments({"op": "voice_note"}, "vm-1") == [
        "voice-note", "--live", "--events", "--vm-id=vm-1"]
    assert voice_note_arguments({"op": "voice_note", "session_id": "a-1", "max_seconds": 12.5, "min_ms": 0,
                                 "wearable": True}, "vm-1") == [
        "voice-note", "--live", "--events", "--vm-id=vm-1", "--session-id=a-1", "--max-seconds=12.5", "--min-ms=0",
        "--wearable"]
    assert voice_note_arguments({"max_seconds": 1, "min_ms": 5000}, "vm-1")[-2:] == [
        "--max-seconds=1", "--min-ms=5000"]
    assert voice_note_arguments({"wearable": False, "session_id": None}, "vm-1") == [
        "voice-note", "--live", "--events", "--vm-id=vm-1"]
    # A message is one value whatever it looks like; a blank one is left out.
    assert voice_note_arguments({"message": "--wearable in Lithuanian"}, "vm-1")[-1] == \
        "--message=--wearable in Lithuanian"
    assert voice_note_arguments({"message": "  "}, "vm-1") == ["voice-note", "--live", "--events", "--vm-id=vm-1"]
    assert voice_note_arguments({"message": "x" * 500}, "vm-1")[-1] == "--message=" + "x" * 500
    # A VM id is one value whatever it looks like.
    assert voice_note_arguments({}, "--wearable")[-1] == "--vm-id=--wearable"


@pytest.mark.parametrize("request_, error", [
    ({"vm_id": "other"}, "no option 'vm_id'"),
    ({"live": False}, "no option 'live'"),
    ({"events": False}, "no option 'events'"),
    ({"in_wav": "/etc/shadow"}, "no option 'in_wav'"),
    ({"session_id": "a b"}, "session_id"),
    ({"session_id": "a/b"}, "session_id"),
    ({"session_id": "x" * 65}, "session_id"),
    ({"session_id": ""}, "session_id"),
    ({"session_id": 7}, "session_id"),
    ({"max_seconds": 0.5}, "max_seconds"),
    ({"max_seconds": 40.5}, "max_seconds"),
    ({"max_seconds": float("nan")}, "max_seconds"),
    ({"max_seconds": float("inf")}, "max_seconds"),
    ({"max_seconds": "30"}, "max_seconds"),
    ({"max_seconds": True}, "max_seconds"),
    ({"min_ms": -1}, "min_ms"),
    ({"min_ms": 5001}, "min_ms"),
    ({"min_ms": 1.5}, "min_ms"),
    ({"min_ms": True}, "min_ms"),
    ({"min_ms": "500"}, "min_ms"),
    ({"wearable": 1}, "wearable must be true or false"),
    ({"wearable": "yes"}, "wearable must be true or false"),
    ({"message": 7}, "message must be"),
    ({"message": "x" * 501}, "message must be"),
    ({"message": "two\nlines"}, "message must be"),
])
def test_arguments_refuse(request_, error):
    with pytest.raises(ValueError, match=error):
        voice_note_arguments({"op": "voice_note", **request_}, "vm-1")


def test_voice_note_event_keeps_only_what_the_command_defines():
    assert voice_note_event(b'{"event": "recording"}\n') == {"event": "recording"}
    assert voice_note_event(b'{"event": "sending", "seconds": 2.5}\n') == {"event": "sending", "seconds": 2.5}
    assert voice_note_event(b'{"event": "sent", "message_id": "m_1:a.b-c"}\n') == {
        "event": "sent", "message_id": "m_1:a.b-c"}
    assert voice_note_event(b'{"event": "failed", "reason": "no_microphone", "more": "x"}\n') == {
        "event": "failed", "reason": "no_microphone"}
    assert voice_note_event(b'{"event": "sending", "seconds": true}\n') == {"event": "sending"}
    assert voice_note_event(b'{"event": "sending", "seconds": -1}\n') == {"event": "sending"}
    assert voice_note_event(b'{"event": "sending", "seconds": Infinity}\n') == {"event": "sending"}
    assert voice_note_event(b'{"event": "sent", "message_id": "a b"}\n') == {"event": "sent"}
    assert voice_note_event(b'{"event": "sent", "message_id": 7}\n') == {"event": "sent"}
    for other in (b"", b"\n", b"text\n", b"[1]\n", b'"sent"\n', b'{"event": "other"}\n',
                  b'{"event": ["sent"]}\n', b'{"type": "sent"}\n', b"\xff\xfe\n"):
        assert voice_note_event(other) is None


def test_the_service_starts_the_packages_own_command_with_a_pipe_for_control(monkeypatch):
    started = []
    monkeypatch.setattr(service_module.reaper, "ReapingPopen", lambda *args, **options: started.append(
        (args, options)))
    service_module.Service._start_voice_note(None, ["voice-note", "--live"])
    assert started == [(([sys.executable, "-m", "musegadget", "voice-note", "--live"],),
                        {"stdin": subprocess.PIPE, "stdout": subprocess.PIPE})]


def test_the_package_runs_voice_note_from_the_command_line():
    # The command the service starts is the real one.
    result = subprocess.run([sys.executable, "-m", "musegadget", "voice-note", "--help"],
                            capture_output=True, text=True, cwd=Path(__file__).parent, check=False)
    assert result.returncode == 0 and "--max-seconds" in result.stdout
