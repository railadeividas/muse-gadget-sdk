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

"""The service's ``wake_word`` op: "Hey Muse" for a program that holds no credentials, and a voice note or call
taking the microphone from it. The command is a stand-in script: no microphone, detector or Muse."""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys

import pytest
import test_local_voice
import test_local_voice_note
from test_local_voice import Session, call, record, records
from test_local_voice_note import start_note
from test_service import ask, run_with_socket

from musegadget import config
from musegadget import service as service_module
from musegadget.service import wake_word_arguments, wake_word_event

# Stands in for `musegadget voice-note --wake-word --events`: listens, then does what its first argument names, and
# stops on a line of standard input or its end, which it writes to the file its second argument names.
FAKE_COMMAND = r"""
import json, signal, sys, time

def say(**event):
    print(json.dumps(event), flush=True)

mode, heard = sys.argv[1], sys.argv[2]
signal.signal(signal.SIGINT, lambda *args: None)   # the service's line ends it; its SIGINT only makes sure
say(event="listening")
if mode == "turn":
    say(event="wake_word")
    say(event="recording")
    say(event="sending", seconds=1.5)
    say(event="sent", message_id="msg-1")
    say(event="listening")
if mode == "fails":
    say(event="failed", reason="wake_word_unavailable")
    sys.exit(1)
if mode == "noisy":
    print("a line that is not JSON")
    print(json.dumps({"event": "made_up"}))
    say(event="sending", seconds=-1)
    say(event="sent", message_id="two words", detail="synthetic detail")
    say(event="failed", reason="error", error_type="OSError", detail="synthetic detail")
    sys.exit(1)
if mode == "deaf":
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    time.sleep(60)
line = sys.stdin.readline()
with open(heard, "w") as f:
    f.write(json.dumps(line))
sys.exit(0)
"""


def with_wake(monkeypatch, tmp_path, check, mode="waits") -> list:
    """Run ``check(service, path, heard)`` with the local wake word on (and voice notes and calls, with their
    stand-ins), a connected session and the stand-in command; ``heard()`` is the line it read. Returns each
    listener's arguments and process."""
    monkeypatch.setenv(config.LOCAL_WAKE_WORD_ENV, "1")
    monkeypatch.setenv(config.LOCAL_VOICE_NOTE_ENV, "1")
    monkeypatch.setenv(config.LOCAL_VOICE_ENV, "1")
    heard_file = tmp_path / "heard.json"
    note_heard = tmp_path / "note-heard.json"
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

        service._start_wake_word = start
        service._start_voice_note = lambda arguments: subprocess.Popen(
            [sys.executable, "-c", test_local_voice_note.FAKE_COMMAND, "waits", str(note_heard)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        service._start_voice_call = lambda arguments: subprocess.Popen(
            [sys.executable, "-c", test_local_voice.FAKE_COMMAND, "waits"],
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)
        await check(service, path, heard)

    run_with_socket(scenario)
    return started


async def listen(path, **options):
    reader, writer = await asyncio.open_unix_connection(str(path))
    writer.write(json.dumps({"op": "wake_word", **options}).encode() + b"\n")
    await writer.drain()
    assert await record(reader) == {"type": "ready"}
    assert await record(reader) == wake_event("listening")
    return reader, writer


async def released(service):
    for _ in range(200):
        if not service._wake_word:
            return
        await asyncio.sleep(0.05)
    pytest.fail("the microphone was never released")


def wake_event(event, **fields):
    return {"type": "wake_word_event", "event": {"event": event, **fields}}


def test_the_wake_word_is_off_unless_the_service_was_told(monkeypatch):
    monkeypatch.delenv(config.LOCAL_WAKE_WORD_ENV, raising=False)
    monkeypatch.setenv(config.LOCAL_VOICE_NOTE_ENV, "1")

    async def check(service, path):
        service._current = Session()
        service._start_wake_word = lambda arguments: pytest.fail("nothing may start")
        assert await ask(path, b'{"op": "wake_word"}\n') == {
            "type": "error", "error": "wake word from this socket is off; set MUSEGADGET_LOCAL_WAKE_WORD=1 "
                                      "in the service's environment"}

    run_with_socket(check)


def test_the_wake_word_needs_the_service_connected(monkeypatch):
    monkeypatch.setenv(config.LOCAL_WAKE_WORD_ENV, "1")

    async def check(service, path):
        service._start_wake_word = lambda arguments: pytest.fail("nothing may start")
        assert await ask(path, b'{"op": "wake_word"}\n') == {"type": "error", "error": "not connected to the Muse"}

    run_with_socket(check)


def test_events_reach_the_client_and_a_line_stops_listening(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reader, writer = await listen(path, session_id="side-1", sensitivity="high", speech_timeout_ms=3000,
                                      end_silence_ms=900, max_seconds=20, min_ms=300, message="In Lithuanian.")
        assert [await record(reader) for _ in range(5)] == [
            wake_event("wake_word"), wake_event("recording"), wake_event("sending", seconds=1.5),
            wake_event("sent", message_id="msg-1"), wake_event("listening")]
        writer.write(b"stop\n")
        await writer.drain()
        assert await records(reader) == [{"type": "ended", "exit_code": 0}]
        writer.close()
        assert not service._wake_word
        assert heard() == "stop\n"

    [(arguments, _)] = with_wake(monkeypatch, tmp_path, check, "turn")
    assert arguments == ["voice-note", "--live", "--events", "--wake-word", "--vm-id=vm-of-the-service",
                         "--session-id=side-1", "--max-seconds=20", "--min-ms=300", "--message=In Lithuanian.",
                         "--wake-sensitivity=high", "--speech-timeout-ms=3000", "--end-silence-ms=900"]


def test_closing_the_connection_stops_listening(monkeypatch, tmp_path):
    async def check(service, path, heard):
        _, writer = await listen(path)
        writer.close()
        await released(service)
        assert heard() == "stop\n"

    [(_, process)] = with_wake(monkeypatch, tmp_path, check)
    assert process.returncode == 0   # it stopped, it was not killed


def test_a_listener_that_fails_ends_with_its_status(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reader, writer = await listen(path)
        assert await records(reader) == [
            wake_event("failed", reason="wake_word_unavailable"), {"type": "ended", "exit_code": 1}]
        writer.close()
        assert not service._wake_word

    with_wake(monkeypatch, tmp_path, check, "fails")


def test_only_the_commands_events_reach_the_client(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reader, writer = await listen(path)
        assert await records(reader) == [
            wake_event("sending"), wake_event("sent"), wake_event("failed", reason="error", error_type="OSError"),
            {"type": "ended", "exit_code": 1}]
        writer.close()

    with_wake(monkeypatch, tmp_path, check, "noisy")


def test_a_voice_note_takes_the_microphone(monkeypatch, tmp_path):
    async def check(service, path, heard):
        listener, listening = await listen(path)
        note, noting = await start_note(path)   # no "microphone in use"
        assert await records(listener) == [{"type": "ended", "exit_code": 0, "reason": "taken_over"}]
        listening.close()
        assert not service._wake_word and service._voice_note
        # Listening again waits until the note is done.
        assert await ask(path, b'{"op": "wake_word"}\n') == {"type": "error", "error": "the microphone is in use"}
        noting.write(b'{"action": "cancel"}\n')
        await noting.drain()
        assert (await records(note))[-1] == {"type": "ended", "exit_code": 0}
        noting.close()
        _, again = await listen(path)
        again.close()
        await released(service)

    assert len(with_wake(monkeypatch, tmp_path, check)) == 2


def test_a_voice_call_takes_the_microphone(monkeypatch, tmp_path):
    async def check(service, path, heard):
        listener, listening = await listen(path)
        reader, writer = await call(path)
        assert await record(reader) == {"type": "ready"}
        assert await record(reader) == {"type": "voice_event", "event": {"event": "connected"}}
        assert await records(listener) == [{"type": "ended", "exit_code": 0, "reason": "taken_over"}]
        listening.close()
        assert not service._wake_word and service._voice_call
        assert await ask(path, b'{"op": "wake_word"}\n') == {"type": "error", "error": "the microphone is in use"}
        writer.close()
        for _ in range(200):
            if not service._voice_call:
                break
            await asyncio.sleep(0.05)
        _, again = await listen(path)
        again.close()
        await released(service)

    with_wake(monkeypatch, tmp_path, check)


def test_a_listener_that_does_not_stop_is_killed_and_the_note_still_starts(monkeypatch, tmp_path):
    monkeypatch.setattr(service_module, "VOICE_STOP_S", 0.3)

    async def check(service, path, heard):
        listener, listening = await listen(path)
        note, noting = await start_note(path)
        assert await records(listener) == [{"type": "ended", "exit_code": -9, "reason": "taken_over"}]
        listening.close()
        noting.write(b'{"action": "cancel"}\n')
        await noting.drain()
        assert (await records(note))[-1] == {"type": "ended", "exit_code": 0}
        noting.close()

    with_wake(monkeypatch, tmp_path, check, "deaf")


def test_one_listener_and_none_while_the_microphone_is_in_use(monkeypatch, tmp_path):
    async def check(service, path, heard):
        _, writer = await listen(path)
        assert await ask(path, b'{"op": "wake_word"}\n') == {"type": "error", "error": "the microphone is in use"}
        writer.close()
        await released(service)
        for busy in ("_voice_note", "_voice_call"):
            setattr(service, busy, True)
            assert await ask(path, b'{"op": "wake_word"}\n') == {
                "type": "error", "error": "the microphone is in use"}
            setattr(service, busy, False)

    assert len(with_wake(monkeypatch, tmp_path, check)) == 1


def test_a_stopping_service_ends_the_listener(monkeypatch, tmp_path):
    async def check(service, path, heard):
        reader, writer = await listen(path)
        service.stop()
        assert (await records(reader))[-1] == {"type": "ended", "exit_code": 0}
        writer.close()
        assert not service._wake_word

    with_wake(monkeypatch, tmp_path, check)


def test_a_bad_option_is_refused_before_anything_starts(monkeypatch, tmp_path):
    async def check(service, path, heard):
        assert await ask(path, b'{"op": "wake_word", "model": "/tmp/x"}\n') == {
            "type": "error", "error": "wake_word has no option 'model'"}

    assert with_wake(monkeypatch, tmp_path, check) == []


def test_arguments_carry_every_option_a_request_may_choose():
    base = ["voice-note", "--live", "--events", "--wake-word", "--vm-id=vm-1"]
    assert wake_word_arguments({"op": "wake_word"}, "vm-1") == base
    assert wake_word_arguments({"sensitivity": "low", "speech_timeout_ms": 100, "end_silence_ms": 5000,
                                "wearable": True}, "vm-1") == [
        *base, "--wearable", "--wake-sensitivity=low", "--speech-timeout-ms=100", "--end-silence-ms=5000"]
    assert wake_word_arguments({"speech_timeout_ms": 10000, "end_silence_ms": 100}, "vm-1")[-2:] == [
        "--speech-timeout-ms=10000", "--end-silence-ms=100"]


@pytest.mark.parametrize("request_, error", [
    ({"vm_id": "other"}, "no option 'vm_id'"),
    ({"wake_model": "/x"}, "no option 'wake_model'"),
    ({"sensitivity": "loud"}, "sensitivity must be"),
    ({"sensitivity": 1}, "sensitivity must be"),
    ({"speech_timeout_ms": 99}, "speech_timeout_ms must be"),
    ({"speech_timeout_ms": 10001}, "speech_timeout_ms must be"),
    ({"speech_timeout_ms": 1.5}, "speech_timeout_ms must be"),
    ({"speech_timeout_ms": True}, "speech_timeout_ms must be"),
    ({"end_silence_ms": 99}, "end_silence_ms must be"),
    ({"end_silence_ms": 5001}, "end_silence_ms must be"),
    ({"end_silence_ms": "700"}, "end_silence_ms must be"),
    ({"max_seconds": 41}, "max_seconds"),
    ({"session_id": "a b"}, "session_id"),
    ({"message": "two\nlines"}, "message must be"),
])
def test_arguments_refuse(request_, error):
    with pytest.raises(ValueError, match=error):
        wake_word_arguments({"op": "wake_word", **request_}, "vm-1")


def test_wake_word_event_keeps_only_what_the_command_defines():
    assert wake_word_event(b'{"event": "ignored"}\n') == {"event": "ignored"}
    assert wake_word_event(b'{"event": "cancelled"}\n') is None   # a push-to-talk note's word, not this one's
    assert wake_word_event(b'{"event": "sent", "message_id": "m-1", "text": "x"}\n') == {
        "event": "sent", "message_id": "m-1"}
