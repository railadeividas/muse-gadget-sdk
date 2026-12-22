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

"""``voice-note --wake-word``: hands-free notes. The microphone is a stand-in sounddevice, the detector a stand-in
that wakes on the blocks a test names, and the Muse a stand-in LinkSession: no audio device, model or network."""

from __future__ import annotations

import io
import json
import os
import signal
import struct
import sys
import threading
import time
import wave
from types import SimpleNamespace
from typing import ClassVar

import pytest
from test_voice_note_cli import Session, events, microphone

from musegadget import cli, config, muse_api, voice_note_wake

LOUD = 1000    # RMS 1000: speech (the firmware's threshold is 512)
QUIET = 0
BLOCK = 960    # 40 ms at 24 kHz, the stand-in stream's block


class Unavailable(RuntimeError):
    pass


class Detector:
    """Wakes on the n-th block fed since it was made or reset, n the next item of ``plan`` (None: never)."""

    plan: ClassVar[list] = []
    made: ClassVar[list] = []

    def __init__(self, model_path=None, sensitivity="default"):
        self.sensitivity = sensitivity
        self.plan = list(type(self).plan)
        self.fire_at = self.plan.pop(0) if self.plan else None
        self.fed = 0
        self.resets = 0
        self.closed = False
        self.changed = threading.Condition()
        Detector.made.append(self)

    def feed(self, pcm):
        assert len(pcm) == BLOCK * 2 * 2 // 3   # resampled to the model's 16 kHz
        self.fed += 1
        return self.fed == self.fire_at

    def reset(self):
        with self.changed:
            self.fed = 0
            self.fire_at = self.plan.pop(0) if self.plan else None
            self.resets += 1
            self.changed.notify_all()

    def wait_resets(self, count):
        with self.changed:
            assert self.changed.wait_for(lambda: self.resets >= count, 10), "the detector was never reset"

    def close(self):
        self.closed = True


@pytest.fixture
def paired(tmp_path, monkeypatch):
    """A paired device with one leased VM, ``target``, and the stand-in session (as test_voice_note_cli's)."""
    monkeypatch.setenv(config.STATE_DIR_ENV, str(tmp_path / "state"))
    config.save_json(config.PAIRING_FILE, {"access_token": "synthetic", "node_id": "gadget-abcdef"})
    monkeypatch.setattr(muse_api, "fetch_vms_with_status",
                        lambda token, root: ([{"vm_id": "target", "vm_auth_token": "synthetic"}], 200))
    monkeypatch.setattr("musegadget.link_client.LinkSession", Session)
    monkeypatch.setattr(Session, "made", [])


@pytest.fixture
def detector(monkeypatch):
    monkeypatch.setattr(Detector, "plan", [3])
    monkeypatch.setattr(Detector, "made", [])
    monkeypatch.setitem(sys.modules, "musegadget.wakeword",
                        SimpleNamespace(WakeWordDetector=Detector, WakeWordUnavailableError=Unavailable))
    return Detector


class Script:
    """Standard input, read by the command's stop thread: once the microphone is open, feeds it ``steps`` (pairs of
    level and block count, or ``("turns", n)``: wait until n turns have ended) from that thread, waits for
    ``resets`` detector resets (each turn ends with one) and ``pause`` seconds, runs ``then``, and returns
    ``line`` (None: never)."""

    def __init__(self, streams, steps=(), resets=0, line="stop\n", pause=0.0, then=None):
        self.streams, self.steps, self.resets, self.line, self.pause, self.then = (
            streams, steps, resets, line, pause, then)

    def readline(self):
        for _ in range(500):
            if self.streams and self.streams[0].active:
                break
            time.sleep(0.01)
        else:
            return ""
        stream = self.streams[0]
        for level, count in self.steps:
            if level == "turns":   # what is heard while a note goes is dropped: wait for the turns to end first
                Detector.made[0].wait_resets(count)
                continue
            for _ in range(count):
                stream.options["callback"](struct.pack(f"<{BLOCK}h", *([level] * BLOCK)), BLOCK, None, None)
        if self.resets:
            Detector.made[0].wait_resets(self.resets)
        time.sleep(self.pause)
        if self.then is not None:
            self.then()
        if self.line is None:   # never: something else stops it
            threading.Event().wait(10)
            return ""
        return self.line


def run(monkeypatch, steps=(), *extra, resets=0, pause=0.0, line="stop\n", then=None, rates=(24000,)):
    streams = microphone(monkeypatch, rates)
    monkeypatch.setattr(sys, "stdin", Script(streams, steps, resets, line, pause, then))
    status = cli.main(["voice-note", "--vm-id", "target", "--live", "--events", "--wake-word", *extra])
    return status, streams


def frames(wav_bytes):
    with wave.open(io.BytesIO(wav_bytes)) as wav:
        assert (wav.getnchannels(), wav.getsampwidth(), wav.getframerate()) == (1, 2, 24000)
        return struct.unpack(f"<{wav.getnframes()}h", wav.readframes(wav.getnframes()))


TURN = [(QUIET, 3), (QUIET, 1), (LOUD, 10), (QUIET, 5)]   # wake on the 3rd block, speech, then 200 ms of silence


def test_a_wake_then_speech_is_sent_as_one_note_and_it_listens_again(paired, detector, monkeypatch, capsys):
    status, streams = run(monkeypatch, TURN, "--end-silence-ms=200", "--session-id=side-1",
                          "--message=In Lithuanian.", resets=1)
    assert status == 0
    assert events(capsys) == [
        {"event": "listening"},
        {"event": "wake_word"},
        {"event": "recording"},
        {"event": "sending", "seconds": 0.8},
        {"event": "sent", "message_id": "msg-1"},
        {"event": "listening"},
    ]
    [session] = Session.made
    [(wav_bytes, session_id, device)] = session.sent
    assert (session_id, device, session.messages) == ("side-1", None, ["In Lithuanian."])
    # Up to 1 s before the speech (here the 4 quiet blocks and the first loud one), the speech, and the silence
    # that ended it.
    samples = frames(wav_bytes)
    assert len(samples) == 19 * BLOCK
    assert set(samples[:4 * BLOCK]) == {QUIET} and set(samples[4 * BLOCK:14 * BLOCK]) == {LOUD}
    assert set(samples[14 * BLOCK:]) == {QUIET}
    # Its own connection, not registered as the device, and closed once the note went.
    assert session.options["register_device"] is False and session.options["vm_id"] == "target"
    # Only an input stream, closed at the end; the detector too.
    [stream] = streams
    assert stream.calls[0] == "start" and stream.calls[-1] == "close"
    assert Detector.made[0].closed and Detector.made[0].sensitivity == "default"


def test_a_wake_that_no_speech_follows_sends_nothing(paired, detector, monkeypatch, capsys):
    status, _ = run(monkeypatch, [(QUIET, 3), (QUIET, 5)], "--speech-timeout-ms=200", resets=1)
    assert status == 0
    assert events(capsys) == [
        {"event": "listening"}, {"event": "wake_word"}, {"event": "ignored"}, {"event": "listening"}]
    assert Session.made == []   # no connection either


def test_a_note_under_min_ms_is_not_sent(paired, detector, monkeypatch, capsys):
    status, _ = run(monkeypatch, TURN, "--end-silence-ms=200", "--min-ms=1000", resets=1)
    assert status == 0
    assert [event["event"] for event in events(capsys)] == [
        "listening", "wake_word", "recording", "too_short", "listening"]
    assert Session.made == []


def test_speech_that_goes_on_is_sent_at_the_limit(paired, detector, monkeypatch, capsys):
    status, _ = run(monkeypatch, [(QUIET, 3), (LOUD, 40)], "--max-seconds=1", resets=1)
    assert status == 0
    assert [event["event"] for event in events(capsys)] == [
        "listening", "wake_word", "recording", "sending", "sent", "listening"]
    # The pre-roll (3 quiet blocks and the first loud one), then 1 s of speech after it.
    [(wav_bytes, _, _)] = Session.made[0].sent
    assert len(frames(wav_bytes)) == 4 * BLOCK + 24000


def test_a_failed_send_is_reported_and_it_listens_again(paired, detector, monkeypatch, capsys):
    monkeypatch.setattr(Detector, "plan", [3, 3])
    calls = []

    async def send_voice(self, wav_bytes, session_id=None, *, message="", output_modality=None, device=None):
        calls.append(wav_bytes)
        if len(calls) == 1:
            raise OSError("synthetic failure")
        return self.answer

    monkeypatch.setattr(Session, "send_voice", send_voice)
    status, _ = run(monkeypatch, [*TURN, ("turns", 1), *TURN], "--end-silence-ms=200", resets=2)
    assert status == 0
    assert events(capsys) == [
        {"event": "listening"}, {"event": "wake_word"}, {"event": "recording"}, {"event": "sending", "seconds": 0.8},
        {"event": "failed", "reason": "error", "error_type": "OSError"}, {"event": "listening"},
        {"event": "wake_word"}, {"event": "recording"}, {"event": "sending", "seconds": 0.8},
        {"event": "sent", "message_id": "msg-1"}, {"event": "listening"},
    ]
    assert len(calls) == 2 and len(Session.made) == 2   # a connection for each note


def test_a_stop_while_recording_drops_the_note(paired, detector, monkeypatch, capsys):
    status, _ = run(monkeypatch, [(QUIET, 3), (LOUD, 3)], pause=0.5)
    assert status == 0
    assert [event["event"] for event in events(capsys)] == ["listening", "wake_word", "recording"]
    assert Session.made == []


@pytest.mark.parametrize("line", ["", "anything\n"])
def test_a_line_or_the_end_of_input_stops_listening(paired, detector, monkeypatch, capsys, line):
    status, streams = run(monkeypatch, line=line)
    assert status == 0
    assert events(capsys) == [{"event": "listening"}]
    assert streams[0].calls[-1] == "close"


def test_sigterm_stops_listening(paired, detector, monkeypatch, capsys):
    status, streams = run(monkeypatch, line=None, then=lambda: os.kill(os.getpid(), signal.SIGTERM))
    assert status == 0
    assert events(capsys) == [{"event": "listening"}]
    assert streams[0].calls[-1] == "close"


def test_not_paired_is_fatal(tmp_path, detector, monkeypatch, capsys):
    monkeypatch.setenv(config.STATE_DIR_ENV, str(tmp_path / "state"))
    status, streams = run(monkeypatch)
    assert status == 1
    assert events(capsys) == [{"event": "failed", "reason": "not_paired"}]
    assert streams == []


def test_no_microphone_is_fatal(paired, detector, monkeypatch, capsys):
    status, streams = run(monkeypatch, rates=())
    assert status == 1
    assert events(capsys) == [{"event": "failed", "reason": "no_microphone"}]
    assert streams == []


def test_no_wake_word_library_is_fatal(paired, monkeypatch, capsys):
    def unavailable(**options):
        raise Unavailable("synthetic: no library")

    monkeypatch.setitem(sys.modules, "musegadget.wakeword",
                        SimpleNamespace(WakeWordDetector=unavailable, WakeWordUnavailableError=Unavailable))
    status, streams = run(monkeypatch)
    assert status == 1
    assert events(capsys) == [{"event": "failed", "reason": "wake_word_unavailable"}]
    assert streams == []


def test_options_reach_the_detector_and_the_turn(paired, detector, monkeypatch, capsys):
    status, _ = run(monkeypatch, [(QUIET, 3), (QUIET, 3)], "--wake-sensitivity=high", "--speech-timeout-ms=100",
                    resets=1)
    assert status == 0
    assert Detector.made[0].sensitivity == "high"
    assert [event["event"] for event in events(capsys)] == ["listening", "wake_word", "ignored", "listening"]


@pytest.mark.parametrize("option", ["--wake-sensitivity=low", "--speech-timeout-ms=300", "--end-silence-ms=300"])
def test_wake_options_need_wake_word(option, monkeypatch, capsys):
    streams = microphone(monkeypatch)
    assert cli.main(["voice-note", "--vm-id", "target", "--live", option]) == 2
    assert "require --wake-word" in capsys.readouterr().err and streams == []


@pytest.mark.parametrize("option", ["--speech-timeout-ms=99", "--speech-timeout-ms=10001", "--end-silence-ms=99",
                                    "--end-silence-ms=5001", "--wake-sensitivity=loud", "--end-silence-ms=1.5"])
def test_wake_options_out_of_range_are_refused(option):
    with pytest.raises(SystemExit):
        cli.main(["voice-note", "--vm-id", "target", "--live", "--wake-word", option])


def test_voiced_is_the_firmwares_energy_judgement():
    assert voice_note_wake.voiced(struct.pack("<4h", 512, -512, 512, -512))
    assert not voice_note_wake.voiced(struct.pack("<4h", 511, -511, 511, -511))
    assert not voice_note_wake.voiced(b"")


def test_the_events_are_json_lines(paired, detector, monkeypatch, capsys):
    run(monkeypatch)
    assert all(json.loads(line) for line in capsys.readouterr().out.splitlines())
