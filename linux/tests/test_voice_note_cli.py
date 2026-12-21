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

"""``voice-note``: push to talk. The microphone is a stand-in sounddevice and the Muse a stand-in LinkSession:
no audio device, network or real pairing."""

from __future__ import annotations

import io
import json
import os
import signal
import struct
import sys
import threading
import wave
from types import SimpleNamespace

import pytest

from musegadget import cli, config, muse_api

SAMPLE = 1000   # every captured sample: a self-made constant, no recording


class PortAudioError(Exception):
    pass


class Stream:
    """A RawInputStream that captures what ``feed`` gives it."""

    def __init__(self, **options):
        self.options = options
        self.active = False
        self.calls = []

    def start(self):
        self.calls.append("start")
        self.active = True

    def abort(self):
        self.calls.append("abort")
        self.active = False

    def close(self):
        self.calls.append("close")
        self.active = False

    def feed(self, seconds):
        """``seconds`` of audio at the stream's rate, in the stream's block size, as the audio thread passes it."""
        rate, block = self.options["samplerate"], self.options["blocksize"]
        for _ in range(round(seconds * rate / block)):
            self.options["callback"](struct.pack(f"<{block}h", *([SAMPLE] * block)), block, None, None)


def microphone(monkeypatch, rates=(24000,)) -> list:
    """A default microphone that takes ``rates``. Returns the streams opened on it. Any output or duplex stream
    fails the test: a voice note plays nothing."""
    streams = []

    def check_input(device, channels, dtype, samplerate):
        if samplerate not in rates:
            raise PortAudioError("Invalid sample rate")

    def input_stream(**options):
        streams.append(Stream(**options))
        return streams[-1]

    def refuse(*args, **options):
        pytest.fail("a voice note opened something other than an input stream")

    monkeypatch.setitem(sys.modules, "sounddevice", SimpleNamespace(
        RawInputStream=input_stream, RawStream=refuse, RawOutputStream=refuse, Stream=refuse, OutputStream=refuse,
        PortAudioError=PortAudioError, check_input_settings=check_input, check_output_settings=refuse,
        query_devices=lambda kind: {"name": "Test Mic", "default_samplerate": 44100.0}))
    return streams


class Control:
    """Standard input: once recording runs, the microphone hears ``seconds`` of audio, then ``line`` comes (from
    the command's reader thread, as an audio thread would feed it). ``line`` None never comes; ``then`` runs
    instead of a line."""

    def __init__(self, streams, line, seconds=1.0, then=None):
        self.streams, self.line, self.seconds, self.then = streams, line, seconds, then
        self.never = threading.Event()

    def readline(self):
        self.streams[0].feed(self.seconds)
        if self.then is not None:
            self.then()
        if self.line is None:
            self.never.wait(10)
            return ""
        return self.line


class Session:
    made = []
    answer = {"ok": True, "status": 200, "response": {"message_id": "msg-1"}}

    def __init__(self, **options):
        self.options = options
        self.sent = []
        self.messages = []
        Session.made.append(self)

    async def run(self, stop):
        await stop.wait()

    async def wait_transport_ready(self, timeout):
        pass

    async def send_voice(self, wav_bytes, session_id=None, *, message="", output_modality=None, device=None):
        self.sent.append((wav_bytes, session_id, device))
        self.messages.append(message)
        return self.answer


@pytest.fixture
def paired(tmp_path, monkeypatch):
    """A paired device with one leased VM, ``target``, and the stand-in session."""
    monkeypatch.setenv(config.STATE_DIR_ENV, str(tmp_path / "state"))
    config.save_json(config.PAIRING_FILE, {"access_token": "synthetic", "node_id": "gadget-abcdef"})
    monkeypatch.setattr(muse_api, "fetch_vms_with_status",
                        lambda token, root: ([{"vm_id": "target", "vm_auth_token": "synthetic"}], 200))
    monkeypatch.setattr("musegadget.link_client.LinkSession", Session)
    monkeypatch.setattr(Session, "made", [])


def note(monkeypatch, line, *extra, seconds=1.0, rates=(24000,), then=None):
    """Run ``voice-note --live --events`` with ``line`` on standard input. Returns its exit status and the streams
    it opened."""
    streams = microphone(monkeypatch, rates)
    monkeypatch.setattr(sys, "stdin", Control(streams, line, seconds, then))
    status = cli.main(["voice-note", "--vm-id", "target", "--live", "--events", *extra])
    return status, streams


def events(capsys):
    """What the command printed on standard output: only JSON lines."""
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def sent(index=0):
    return Session.made[0].sent[index]


def frames(wav_bytes):
    with wave.open(io.BytesIO(wav_bytes)) as wav:
        assert (wav.getnchannels(), wav.getsampwidth(), wav.getframerate()) == (1, 2, 24000)
        return wav.readframes(wav.getnframes())


def test_send_records_and_sends_one_wav(paired, monkeypatch, capsys):
    status, streams = note(monkeypatch, "send\n", "--session-id", "side-1")
    assert status == 0
    assert events(capsys) == [
        {"event": "recording"},
        {"event": "connected"},
        {"event": "sending", "seconds": 1.0},
        {"event": "sent", "message_id": "msg-1"},
    ]
    pcm = frames(sent()[0])
    assert len(pcm) == 2 * 24000 and set(struct.unpack(f"<{len(pcm) // 2}h", pcm)) == {SAMPLE}
    assert sent()[1:] == ("side-1", None)
    # Like voice-call: no registration of its own, and no app id.
    options = Session.made[0].options
    assert options["register_device"] is False and options["app_id"] is None and options["vm_id"] == "target"
    # Only an input stream, at the call's rate, closed at the end.
    [stream] = streams
    assert stream.options["samplerate"] == 24000 and stream.options["channels"] == 1
    assert stream.options["dtype"] == "int16" and stream.calls[0] == "start" and stream.calls[-1] == "close"


def test_an_empty_line_sends_too(paired, monkeypatch, capsys):
    status, _ = note(monkeypatch, "\n")
    assert status == 0 and events(capsys)[-1] == {"event": "sent", "message_id": "msg-1"}


def test_a_message_goes_with_the_audio(paired, monkeypatch, capsys):
    assert note(monkeypatch, "send\n", "--message=The voice note is in Lithuanian.")[0] == 0
    assert Session.made[0].messages == ["The voice note is in Lithuanian."]


def test_no_message_sends_the_audio_alone(paired, monkeypatch, capsys):
    assert note(monkeypatch, "send\n")[0] == 0
    assert Session.made[0].messages == [""]


@pytest.mark.parametrize("message", ["x" * 501, "two\nlines"])
def test_a_message_too_long_or_on_two_lines_is_refused(paired, monkeypatch, capsys, message):
    with pytest.raises(SystemExit):
        note(monkeypatch, "send\n", f"--message={message}")


def test_wearable_asks_for_short_answers(paired, monkeypatch, capsys):
    assert note(monkeypatch, "send\n", "--wearable")[0] == 0
    assert sent()[1:] == (None, "mcu-wearable")


@pytest.mark.parametrize("line", ["cancel\n", "", "something else\n"])
def test_cancel_end_of_input_or_any_other_line_sends_nothing(paired, monkeypatch, capsys, line):
    status, streams = note(monkeypatch, line)
    assert status == 0
    found = [event for event in events(capsys) if event["event"] != "connected"]
    assert found == [{"event": "recording"}, {"event": "cancelled"}]
    assert all(not session.sent for session in Session.made)
    assert streams[0].calls[-1] == "close"


def test_reaching_max_seconds_sends_by_itself(paired, monkeypatch, capsys):
    status, _ = note(monkeypatch, None, "--max-seconds", "1.5", seconds=3)
    assert status == 0
    assert events(capsys)[-2:] == [{"event": "sending", "seconds": 1.5}, {"event": "sent", "message_id": "msg-1"}]
    assert len(frames(sent()[0])) == 2 * 36000   # what was said past the limit is not kept


def test_a_note_shorter_than_min_ms_is_not_sent(paired, monkeypatch, capsys):
    status, _ = note(monkeypatch, "send\n", "--min-ms", "500", seconds=0.2)
    assert status == 0
    found = [event for event in events(capsys) if event["event"] != "connected"]
    assert found == [{"event": "recording"}, {"event": "too_short"}]
    assert all(not session.sent for session in Session.made)


def test_nothing_recorded_is_too_short_even_without_a_minimum(paired, monkeypatch, capsys):
    status, _ = note(monkeypatch, "send\n", "--min-ms", "0", seconds=0)
    assert status == 0 and events(capsys)[-1] == {"event": "too_short"}


def test_48_khz_capture_is_decimated_to_24_khz(paired, monkeypatch, capsys):
    status, streams = note(monkeypatch, "send\n", rates=(48000,))
    assert status == 0
    assert streams[0].options["samplerate"] == 48000 and streams[0].options["blocksize"] == 1920
    pcm = frames(sent()[0])
    assert len(pcm) == 2 * 24000
    # Past the filter's start, a constant stays that constant.
    assert set(struct.unpack(f"<{len(pcm) // 2}h", pcm)[100:]) == {SAMPLE}


def test_no_microphone_fails_before_connecting(paired, monkeypatch, capsys):
    monkeypatch.setattr(muse_api, "fetch_vms_with_status", lambda *unused: pytest.fail("no lookup"))
    status, streams = note(monkeypatch, "send\n", rates=())
    assert status == 1 and not streams
    assert events(capsys) == [{"event": "failed", "reason": "no_microphone"}]


@pytest.mark.parametrize("pairing", [None, {"access_token": "synthetic"}])
def test_a_device_that_is_not_paired_records_nothing(paired, monkeypatch, capsys, pairing):
    if pairing is None:
        (config.state_dir() / config.PAIRING_FILE).unlink()
    else:
        config.save_json(config.PAIRING_FILE, pairing)   # made before node ids were stored
    status, streams = note(monkeypatch, "send\n")
    assert status == 1 and not streams
    assert events(capsys) == [{"event": "failed", "reason": "not_paired"}]


def test_a_refused_note_fails_by_its_class_only(paired, monkeypatch, capsys):
    monkeypatch.setattr(Session, "answer", {"ok": False, "status": 403, "error": "synthetic detail"})
    status, _ = note(monkeypatch, "send\n")
    output = capsys.readouterr()
    assert status == 1
    assert [json.loads(line) for line in output.out.splitlines()][-1] == {
        "event": "failed", "reason": "error", "error_type": "RequestRejected"}
    assert "Voice note failed (RequestRejected)." in output.err
    assert "synthetic detail" not in output.out + output.err


def test_an_unknown_vm_fails_without_sending(paired, monkeypatch, capsys):
    streams = microphone(monkeypatch)
    monkeypatch.setattr(sys, "stdin", Control(streams, None))
    assert cli.main(["voice-note", "--vm-id", "other", "--live", "--events"]) == 1
    assert events(capsys) == [
        {"event": "recording"}, {"event": "failed", "reason": "error", "error_type": "ValueError"}]
    assert streams[0].calls[-1] == "close"


def test_a_message_id_that_is_not_an_id_is_left_out(paired, monkeypatch, capsys):
    monkeypatch.setattr(Session, "answer", {"ok": True, "status": 200, "response": {"message_id": "two words"}})
    assert note(monkeypatch, "send\n")[0] == 0
    assert events(capsys)[-1] == {"event": "sent"}


def test_ctrl_c_while_recording_cancels(paired, monkeypatch, capsys):
    status, _ = note(monkeypatch, None, then=lambda: os.kill(os.getpid(), signal.SIGINT))
    assert status == 0
    assert events(capsys)[-1] == {"event": "cancelled"}
    assert all(not session.sent for session in Session.made)


def test_without_events_a_person_reads_lines(paired, monkeypatch, capsys):
    streams = microphone(monkeypatch)
    monkeypatch.setattr(sys, "stdin", Control(streams, "\n"))
    assert cli.main(["voice-note", "--vm-id", "target", "--live"]) == 0
    out = capsys.readouterr().out
    assert out.startswith("Recording.") and "Sending 1.0 s." in out and out.endswith("Sent to your Muse.\n")


def test_live_is_required(paired, capsys):
    assert cli.main(["voice-note", "--vm-id", "target", "--events"]) == 2
    assert "--live" in capsys.readouterr().err


@pytest.mark.parametrize("extra", [
    ["--max-seconds", "0.5"], ["--max-seconds", "41"], ["--max-seconds", "nan"], ["--max-seconds", "x"],
    ["--min-ms", "-1"], ["--min-ms", "5001"], ["--min-ms", "1.5"],
    ["--session-id", "a b"], ["--session-id", "x" * 65], ["--session-id", ""],
])
def test_out_of_range_options_are_usage_errors(capsys, extra):
    with pytest.raises(SystemExit) as exit_:
        cli.main(["voice-note", "--vm-id", "target", "--live", *extra])
    assert exit_.value.code == 2
