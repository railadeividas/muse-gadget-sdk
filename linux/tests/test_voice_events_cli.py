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

"""``voice-call --events``: the call's steps as JSON lines for the program that runs the command."""

from __future__ import annotations

import asyncio
import json
import sys
import wave
from types import SimpleNamespace

import pytest

from musegadget import cli, config, muse_api, voice_call
from test_voice_call import TONE
from test_wakeword_cli import Detector, prepare_audio


class Session:
    def __init__(self, **options):
        assert options["register_device"] is False

    async def run(self, stop):
        await stop.wait()

    async def wait_transport_ready(self, timeout):
        pass


def stub_call(monkeypatch, *results):
    """Calls that end as ``results`` say, in turn: a reason, or an exception to raise."""
    pending = list(results)

    class Call:
        def __init__(self, session, **options):
            pass

        async def run(self, source, output, **options):
            result = pending.pop(0)
            if isinstance(result, BaseException):
                raise result
            return result

    monkeypatch.setattr(voice_call, "VoiceCall", Call)
    monkeypatch.setattr("musegadget.link_client.LinkSession", Session)
    monkeypatch.setattr(muse_api, "fetch_vms_with_status",
                        lambda token, root: ([{"vm_id": "target", "vm_auth_token": "synthetic"}], 200))


def wav_call(tmp_path, monkeypatch):
    """A paired device and the arguments of a call from a WAV file."""
    monkeypatch.setenv(config.STATE_DIR_ENV, str(tmp_path / "state"))
    config.save_json(config.PAIRING_FILE, {"access_token": "synthetic", "node_id": "gadget-abcdef"})
    in_wav = tmp_path / "in.wav"
    with wave.open(str(in_wav), "wb") as wav:
        wav.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
        wav.writeframes(TONE)
    return ["voice-call", "--vm-id", "target", "--in-wav", str(in_wav), "--out-wav", str(tmp_path / "out.wav")]


def events(capsys):
    """What the command printed on standard output: only JSON lines."""
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_events_tell_a_call_connected_and_how_it_ended(tmp_path, monkeypatch, capsys):
    args = wav_call(tmp_path, monkeypatch)
    stub_call(monkeypatch, "remote_stop")
    assert cli.main(args + ["--events"]) == 0
    assert events(capsys) == [
        {"event": "connected"},
        {"event": "ended", "reason": "remote_stop", "listening": False},
    ]


def test_without_events_the_command_prints_its_usual_line(tmp_path, monkeypatch, capsys):
    args = wav_call(tmp_path, monkeypatch)
    stub_call(monkeypatch, "remote_stop")
    assert cli.main(args) == 0
    assert capsys.readouterr().out == "Voice call ended: remote_stop.\n"


def test_events_name_a_failure_by_its_class_only(tmp_path, monkeypatch, capsys):
    args = wav_call(tmp_path, monkeypatch)
    stub_call(monkeypatch, OSError("synthetic detail that must not be printed"))
    assert cli.main(args + ["--events"]) == 1
    output = capsys.readouterr()
    assert [json.loads(line) for line in output.out.splitlines()] == [
        {"event": "connected"},
        {"event": "failed", "reason": "error", "error_type": "OSError"},
    ]
    assert "Voice call failed (OSError)." in output.err
    assert "synthetic detail" not in output.out + output.err


def test_events_tell_a_stopped_call(tmp_path, monkeypatch, capsys):
    args = wav_call(tmp_path, monkeypatch)
    stub_call(monkeypatch, asyncio.CancelledError())
    assert cli.main(args + ["--events"]) == 130
    assert events(capsys) == [{"event": "connected"}, {"event": "stopped"}]


@pytest.mark.parametrize("pairing", [None, {"access_token": "synthetic"}])
def test_events_tell_a_device_that_is_not_paired(tmp_path, monkeypatch, capsys, pairing):
    args = wav_call(tmp_path, monkeypatch)
    if pairing is None:
        (config.state_dir() / config.PAIRING_FILE).unlink()
    else:
        config.save_json(config.PAIRING_FILE, pairing)   # made before node ids were stored
    monkeypatch.setattr(muse_api, "fetch_vms_with_status", lambda *unused: pytest.fail("no lookup"))
    assert cli.main(args + ["--events"]) == 1
    assert events(capsys) == [{"event": "failed", "reason": "not_paired"}]


def test_events_follow_wake_word_listening_from_call_to_call(tmp_path, monkeypatch, capsys):
    prepare_audio(tmp_path, monkeypatch, TONE)
    monkeypatch.setattr(Detector, "fire_at", 1)
    from musegadget import voice_audio

    class Live:
        async def frames(self):
            yield TONE
            await asyncio.Event().wait()

        def close(self):
            pass

    monkeypatch.setattr(voice_audio, "LiveAudio", Live)
    stub_call(monkeypatch, "idle_timeout", asyncio.CancelledError())
    assert cli.main(["voice-call", "--vm-id", "target", "--live", "--wake-word", "--events"]) == 130
    assert events(capsys) == [
        {"event": "listening"},
        {"event": "wake_word"},
        {"event": "connected"},
        {"event": "ended", "reason": "idle_timeout", "listening": True},
        {"event": "listening"},
        {"event": "wake_word"},
        {"event": "connected"},
        {"event": "stopped"},
    ]


def test_events_tell_a_wake_word_that_is_not_available(tmp_path, monkeypatch, capsys):
    args = prepare_audio(tmp_path, monkeypatch, TONE)

    def unavailable(**unused):
        raise RuntimeError("no detector library")

    monkeypatch.setitem(sys.modules, "musegadget.wakeword", SimpleNamespace(
        WakeWordDetector=unavailable, WakeWordUnavailableError=RuntimeError))
    assert cli.main(args + ["--events"]) == 1
    assert events(capsys) == [{"event": "failed", "reason": "wake_word_unavailable"}]


@pytest.mark.parametrize("extra", [["--mic-stats"], ["--video-out", "call.h264"], ["--video-player"]])
def test_events_are_for_voice_only_calls_without_mic_stats(capsys, extra):
    assert cli.main(["voice-call", "--vm-id", "target", "--live", "--events"] + extra) == 2
    output = capsys.readouterr()
    assert "--events" in output.err and not output.out
