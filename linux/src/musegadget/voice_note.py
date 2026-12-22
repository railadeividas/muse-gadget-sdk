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

"""Push-to-talk voice notes: the microphone recorded into memory, then sent as one WAV.

A voice note is not a call: nothing plays, and Muse gets the recording only once it is finished, through
``LinkSession.send_voice()``, then transcribes it and answers in the chat. ``musegadget voice-note`` (cli.py) runs
it; the service's ``voice_note`` op (service.py) runs that command for a program that holds no credentials.
"""

from __future__ import annotations

import asyncio
import io
import re
import sys
import threading
import wave

# Nothing of audio capture is imported here, only where a note records or is made (NoteRecorder, seconds(), wav()):
# the service reads this module's limits, and the service never loads capture (test_wakeword_cli.py).

# The most characters of text a note may carry next to its audio (``voice-note --message``): an instruction such as
# the language it is spoken in, not a message of its own.
MAX_MESSAGE_CHARS = 500


def one_line(text: str) -> bool:
    """Whether ``text`` has no control character (no line break, tab or NUL): what a note's message may hold."""
    return not any(ord(char) < 0x20 or ord(char) == 0x7F for char in text)


# How long a note may be. At 24 kHz, 16-bit mono, send_voice()'s 2 MiB (link_client.MAX_VOICE_BYTES) hold about
# 43 s of WAV audio; 40 s leaves room for the header.
MIN_SECONDS = 1.0
MAX_SECONDS = 40.0
DEFAULT_SECONDS = 30.0
# A note shorter than this many milliseconds is not sent (a tap on the button, not something said).
MAX_MIN_MS = 5000
DEFAULT_MIN_MS = 500
# A message id Muse's acknowledgement names, as `voice-note --events` reports it: an id, never text.
MESSAGE_ID_RE = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
# How often recording checks that the microphone is still there.
DEVICE_POLL_S = 0.1

# Hands-free notes (``voice-note --wake-word``, voice_note_wake.py): "Hey Muse", then what is said. The limits are
# the ESP32 firmware's (esp32/components/muse_wakeword/Kconfig): how long the speech may take to start after the
# wake (MUSE_WAKEWORD_START_TIMEOUT_MS), how much trailing silence ends it (MUSE_WAKEWORD_END_SILENCE_MS), and how
# long it may be (MUSE_WAKEWORD_MAX_CAPTURE_MS). Here so the service checks a request without loading capture.
WAKE_SENSITIVITIES = ("low", "default", "high")
MIN_SPEECH_TIMEOUT_MS = 100
MAX_SPEECH_TIMEOUT_MS = 10000
DEFAULT_SPEECH_TIMEOUT_MS = 2500
MIN_END_SILENCE_MS = 100
MAX_END_SILENCE_MS = 5000
DEFAULT_END_SILENCE_MS = 700
DEFAULT_WAKE_SECONDS = 15.0


class NoMicrophone(OSError):
    """The default microphone is missing, or offers neither 24 kHz nor 48 kHz."""


class NoteRecorder:
    """Mono 16-bit capture from the default microphone into memory: at most ``max_seconds`` of 24 kHz audio, so
    memory stays bounded however long recording is left on.

    Only an input stream, never a duplex or an output one: a voice note plays nothing, and some PortAudio and ALSA
    pairs crash in a duplex stream. 48 kHz capture is decimated to 24 kHz in the audio callback, as LiveAudio does.
    ``on_full`` is called once, from the audio thread, when the limit is reached; recording stops there.
    """

    def __init__(self, max_seconds: float, on_full=None) -> None:
        from musegadget.voice_call import SAMPLE_RATE

        self._limit = int(max_seconds * SAMPLE_RATE) * 2
        self._pcm = bytearray()
        self._lock = threading.Lock()
        self._recording = True
        self._on_full = on_full
        self._stream = open_microphone(self._callback)
        self._closed = False

    def _callback(self, data: bytes) -> None:
        with self._lock:
            if not self._recording:
                return
            self._pcm += data[:self._limit - len(self._pcm)]
            full = len(self._pcm) >= self._limit
            if full:
                self._recording = False
        if full and self._on_full is not None:
            self._on_full()

    async def watch(self) -> None:
        """Raise OSError once the microphone stops (unplugged, say); never returns otherwise."""
        while self._stream.active:
            await asyncio.sleep(DEVICE_POLL_S)
        raise OSError("audio device stopped")

    def stop(self) -> bytes:
        """End recording and return it: 24 kHz PCM16LE mono."""
        with self._lock:
            self._recording = False
            return bytes(self._pcm)

    def close(self) -> None:
        """Close the microphone. Safe to call again."""
        if self._closed:
            return
        self._closed = True
        try:
            self._stream.abort()
        finally:
            self._stream.close()


def open_microphone(callback):
    """Open and start an input stream on the default microphone, and return it: ``callback(pcm)`` gets each block
    as 24 kHz PCM16LE mono bytes, on the audio thread (48 kHz capture decimated, as LiveAudio does). Only an input
    stream, never a duplex or an output one. Raises NoMicrophone when there is no usable microphone."""
    from musegadget.voice_audio import Pcm48To24, _choose_capture_rate
    from musegadget.voice_call import FRAME_SAMPLES, SAMPLE_RATE

    try:
        import sounddevice
    except ImportError as exc:
        raise RuntimeError("live audio requires musegadget[voice] and PortAudio") from exc
    if sys.byteorder != "little":
        raise RuntimeError("live audio requires a little-endian host")
    rate = _choose_capture_rate(sounddevice)
    if rate is None:
        raise NoMicrophone("the default microphone is missing or supports neither 24 kHz nor 48 kHz")
    decimator = Pcm48To24() if rate != SAMPLE_RATE else None

    def on_block(indata, frames, timing, status) -> None:
        data = bytes(indata)
        callback(decimator.feed(data) if decimator is not None else data)

    try:
        stream = sounddevice.RawInputStream(
            samplerate=rate, blocksize=FRAME_SAMPLES * rate // SAMPLE_RATE, channels=1, dtype="int16",
            callback=on_block,
        )
    except sounddevice.PortAudioError as exc:
        raise NoMicrophone("the default microphone could not be opened") from exc
    try:
        stream.start()
    except BaseException as exc:
        stream.close()
        if isinstance(exc, sounddevice.PortAudioError):
            raise NoMicrophone("the default microphone could not be started") from exc
        raise
    return stream


def seconds(pcm: bytes) -> float:
    """How long 24 kHz PCM16 mono audio lasts."""
    from musegadget.voice_call import SAMPLE_RATE

    return len(pcm) / (2 * SAMPLE_RATE)


def wav(pcm: bytes) -> bytes:
    """24 kHz PCM16LE mono audio as a WAV file, in memory."""
    from musegadget.voice_call import SAMPLE_RATE

    buffer = io.BytesIO()
    with wave.open(buffer, "wb") as out:
        out.setparams((1, 2, SAMPLE_RATE, 0, "NONE", "not compressed"))
        out.writeframes(pcm)
    return buffer.getvalue()
