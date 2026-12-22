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

"""Hands-free voice notes: "Hey Muse", then what is said, sent as one voice note (``voice-note --wake-word``).

The ESP32 firmware's hands-free turn (esp32/main/voice.c, ``wake_speech_follows()`` and ``record()``), on the
Linux detector (wakeword.py):

- While listening, the detector hears every block and the last second is kept (the pre-roll). Nothing leaves the
  device.
- After a wake, nothing is sent unless speech follows within the speech timeout: a wake that no speech follows is
  ignored. Speech is the firmware's energy judgement (``muse_wakeword_energy_voiced``: a block's RMS at least
  ``SPEECH_RMS``).
- The note starts with up to 1 s of the audio before that speech, and ends after the end silence of blocks that
  are not speech, or once the speech after the pre-roll reaches the limit.

``HandsFree`` is that state, fed 24 kHz PCM16LE mono blocks; it opens nothing and sends nothing. Times are counted
in samples, so they do not depend on when blocks arrive.
"""

from __future__ import annotations

import sys
from array import array
from collections import deque

from musegadget.voice_call import SAMPLE_RATE

PREROLL_BYTES = SAMPLE_RATE * 2   # 1 s, the firmware's PREROLL_FRAMES
# MUSE_WAKEWORD_ENERGY_RMS_DEFAULT (esp32/components/muse_wakeword/include/muse_wakeword.h): about -36 dBFS.
SPEECH_RMS = 512


def voiced(pcm: bytes, rms: int = SPEECH_RMS) -> bool:
    """Whether a block of PCM16LE counts as speech: its RMS is at least ``rms``."""
    samples = array("h")
    samples.frombytes(pcm[:len(pcm) - len(pcm) % 2])
    if sys.byteorder != "little":
        samples.byteswap()
    if not samples:
        return False
    return sum(sample * sample for sample in samples) >= rms * rms * len(samples)


def _bytes(milliseconds: float) -> int:
    return int(SAMPLE_RATE * milliseconds / 1000) * 2


class HandsFree:
    """One microphone's hands-free notes: feed it blocks, and it says what happened.

    ``feed`` returns a list of events, each a tuple: ``("wake_word",)``, ``("ignored",)`` (no speech followed;
    listening again), ``("recording",)`` (speech started) and ``("note", pcm)`` (the note to send). After a note,
    it takes no more audio until ``reset``, which listens again from nothing.
    """

    LISTENING, WAITING, RECORDING, DONE = "listening", "waiting", "recording", "done"

    def __init__(self, detector, *, speech_timeout_ms: float, end_silence_ms: float, max_seconds: float) -> None:
        self._detector = detector
        # The detector's own native resampler when it has one: the Python filter costs far more CPU.
        native = getattr(detector, "resampler", None)
        if callable(native):
            self._resampler = native()
        else:
            from musegadget.wakeword_input import Pcm24To16

            self._resampler = Pcm24To16()
        self._speech_timeout = _bytes(speech_timeout_ms)
        self._end_silence = _bytes(end_silence_ms)
        self._cap = _bytes(max_seconds * 1000)
        self._preroll: deque[bytes] = deque()
        self._preroll_bytes = 0
        self.state = self.LISTENING
        self._note = bytearray()
        self._waited = self._speech = self._silent = 0

    def _keep(self, pcm: bytes) -> None:
        self._preroll.append(pcm)
        self._preroll_bytes += len(pcm)
        while self._preroll_bytes > PREROLL_BYTES:
            excess = self._preroll_bytes - PREROLL_BYTES
            first = self._preroll.popleft()
            if len(first) > excess:
                self._preroll.appendleft(first[excess:])
                self._preroll_bytes -= excess
            else:
                self._preroll_bytes -= len(first)

    def feed(self, pcm: bytes) -> list[tuple]:
        if self.state == self.LISTENING:
            self._keep(pcm)
            if self._detector.feed(self._resampler.feed(pcm)):
                self.state, self._waited = self.WAITING, 0
                return [("wake_word",)]
            return []
        if self.state == self.WAITING:
            # Only the pre-roll hears this: the detector waits, as the firmware's does.
            self._keep(pcm)
            if voiced(pcm):
                self._note = bytearray(b"".join(self._preroll))
                self._preroll.clear()
                self._preroll_bytes = 0
                self.state, self._speech, self._silent = self.RECORDING, 0, 0
                return [("recording",)]
            self._waited += len(pcm)
            if self._waited >= self._speech_timeout:
                self.reset()
                return [("ignored",)]
            return []
        if self.state == self.RECORDING:
            take = pcm[:max(0, self._cap - self._speech)]
            self._note += take
            self._speech += len(take)
            self._silent = 0 if voiced(pcm) else self._silent + len(pcm)
            if self._silent >= self._end_silence or self._speech >= self._cap:
                self.state = self.DONE
                note, self._note = bytes(self._note), bytearray()
                return [("note", note)]
        return []

    def reset(self) -> None:
        """Listen again, from nothing: no pre-roll, no note, and the detector's and resampler's state cleared."""
        self._detector.reset()
        self._resampler.reset()
        self._preroll.clear()
        self._preroll_bytes = 0
        self._note = bytearray()
        self.state = self.LISTENING

    def close(self) -> None:
        close = getattr(self._resampler, "close", None)
        if callable(close):
            close()   # the native resampler's memory, now rather than at GC
