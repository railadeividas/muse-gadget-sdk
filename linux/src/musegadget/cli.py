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

"""``musegadget`` command line."""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys

from musegadget import __version__, config, doctor, identity, tls
from musegadget.pair import SETUP_WINDOW_S, BluetoothUnavailable, PairOutcome, SetupWindow, pair

log = logging.getLogger("musegadget")

# EX_CONFIG: the trust store needs fixing first, so the systemd unit doesn't restart on it.
EXIT_TRUST_STORE = 78
# Seconds a call started by a wake word waits for the caller to speak.
WAKE_SPEECH_TIMEOUT = 5.0


def _setup_open(window: SetupWindow) -> None:
    if not window.has_sdk_token:
        print("No SDK token yet. Get one at gadgets.muse.ai and run "
              "`bash install.sh --sdk-token mgst_…`; gadgets without one will stop pairing.",
              file=sys.stderr)
    print(f"Setup open for {window.timeout_s // 60} minutes. In the Muse app, add a device")
    print(f"and choose {window.ble_name}.")


def cmd_pair(args: argparse.Namespace) -> int:
    def tell(event, **fields):
        """With --events, one step of setup as a JSON record (flushed, since the reader is a program on a pipe).
        The fields are words and numbers this command chose, never text from the app or an error."""
        if args.events:
            print(json.dumps({"event": event, **fields}), flush=True)

    def opened(window: SetupWindow) -> None:
        if args.events:
            tell("open", ble_name=window.ble_name, timeout_s=window.timeout_s)
        else:
            _setup_open(window)

    try:
        result = pair(on_open=opened, force=args.force, timeout_s=args.timeout)
    except BluetoothUnavailable as exc:
        print(exc, file=sys.stderr)
        tell("ended", outcome="bluetooth_unavailable")
        return 1
    tell("ended", outcome=result.outcome.value)
    if result.outcome is PairOutcome.PAIRED:
        if not args.events:
            print("Paired.")
        return 0
    print({
        PairOutcome.ALREADY_PAIRED: "Already paired. Run `musegadget unpair` first, or pass --force.",
        PairOutcome.INVALID_SDK_TOKEN: f"Can't pair: {result.sdk_token_problem}.",
        PairOutcome.WINDOW_CLOSED: "Setup window closed without pairing.",
    }[result.outcome], file=sys.stderr)
    return 1


def cmd_run(args: argparse.Namespace) -> int:
    from musegadget import commands
    from musegadget.executor import Account, Executor
    from musegadget.service import run_service

    tls.client_context()
    if os.geteuid() == 0:
        if not args.run_as:
            print("Pass --run-as ACCOUNT (the account whose permissions commands get).",
                  file=sys.stderr)
            return 1
        try:
            account = Account.lookup(args.run_as)
        except KeyError:
            print(f"Account {args.run_as!r} does not exist. Create it, or pass --run-as.",
                  file=sys.stderr)
            return 1
    else:
        account = Account.current()
    try:
        sdk_token = config.sdk_token()
    except ValueError as exc:
        log.warning("running without an SDK token: %s", exc)
        sdk_token = None
    log.info("musegadget %s: commands run as %s", __version__, account.name)
    drop_ins = commands.load(config.commands_dir())
    run_service(identity.load_or_create(), Executor(account, drop_ins), sdk_token)
    return 0


_IMAGE_TYPES = {".jpg": "image/jpeg", ".jpeg": "image/jpeg", ".png": "image/png",
                ".gif": "image/gif", ".webp": "image/webp"}


def _read_image(path: str) -> dict | None:
    """Check a picture's type and size before reading it; print why not."""
    import base64
    import stat

    from musegadget.link_client import MAX_IMAGE_BYTES

    name = os.path.basename(path)
    mime_type = _IMAGE_TYPES.get(os.path.splitext(path)[1].lower())
    if mime_type is None:
        print(f"{name} is not a JPEG, PNG, GIF or WebP image", file=sys.stderr)
        return None
    too_big = f"images must be 2 MiB ({MAX_IMAGE_BYTES:,} bytes) or less"
    try:
        info = os.stat(path)
        if not stat.S_ISREG(info.st_mode):
            print(f"{name} is not a regular file", file=sys.stderr)
            return None
        if info.st_size > MAX_IMAGE_BYTES:
            print(f"{name} is {info.st_size:,} bytes; {too_big}", file=sys.stderr)
            return None
        with open(path, "rb") as f:
            data = f.read(MAX_IMAGE_BYTES + 1)
    except OSError as exc:
        print(f"Could not read {path}: {exc}", file=sys.stderr)
        return None
    if not data:
        print(f"{name} is empty", file=sys.stderr)
        return None
    if len(data) > MAX_IMAGE_BYTES:  # it grew after the check
        print(f"{name} is over the limit; {too_big}", file=sys.stderr)
        return None
    return {"filename": name, "mime_type": mime_type,
            "data_base64": base64.b64encode(data).decode("ascii")}


def _wait_seconds(value: str) -> int:
    from musegadget.service import MAX_WAIT_S

    try:
        seconds = int(value)
    except ValueError:
        seconds = 0
    if not 1 <= seconds <= MAX_WAIT_S:
        raise argparse.ArgumentTypeError(f"must be a whole number of seconds from 1 to {MAX_WAIT_S}")
    return seconds


def cmd_chat(args: argparse.Namespace) -> int:
    # Imported here so other commands, the service included, never load curses.
    from musegadget.terminal_chat import command
    return command(args)


def cmd_send_user_msg(args: argparse.Namespace) -> int:
    import json
    import socket

    message = sys.stdin.read() if args.message == ["-"] else " ".join(args.message)
    request = {"message": message}
    if args.session_id:
        request["session_id"] = args.session_id
    if args.image:
        image = _read_image(args.image)
        if image is None:
            return 1
        request["image"] = image
    if args.wait:
        request["wait"] = args.wait
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(args.wait + 30 if args.wait else 90)
            sock.connect(str(config.socket_path()))
            sock.sendall(json.dumps(request).encode() + b"\n")
            reply = json.loads(sock.makefile("rb").readline())
    except (OSError, ValueError) as exc:
        print(f"Could not reach the musegadget service: {exc}", file=sys.stderr)
        return 1
    if not reply.get("ok"):
        unknown = reply.get("sent") == "unknown"
        prefix = "May not have been delivered" if unknown else "Not delivered"
        print(f"{prefix}: {reply.get('error') or reply}", file=sys.stderr)
        return 1
    if args.wait:
        from musegadget.link_client import printable

        text, detail = reply.get("reply"), printable(str(reply.get("detail") or ""))
        if not isinstance(text, str):
            print(f"Sent to your Muse, but got no answer: {detail}", file=sys.stderr)
            return 3
        if text:
            print(text)
        else:
            print("Muse finished without a text answer.", file=sys.stderr)
        if reply.get("partial"):
            print(f"Muse was still answering: {detail}", file=sys.stderr)
            return 3
        return 0
    print("Sent to your Muse.")
    return 0


async def _vm_session(ident, vm_id: str, app_id):
    """A LinkSession for one voice call or voice note, not yet running, and the node id it goes as.

    It goes to the leased VM whose session id is exactly ``vm_id``, with the saved pairing as it is now, does not
    register the device (so the service's registration stays), and sends only while that pairing is the saved one.
    """
    import asyncio

    from musegadget import muse_api, server_hosts
    from musegadget.link_client import DeviceDescription, LinkSession

    current_pairing = config.load_json(config.PAIRING_FILE)
    if not current_pairing or not current_pairing.get("access_token"):
        raise ConnectionError("paired device credentials are no longer available")
    # This call's pairing names the id its tokens are for (a pair --force
    # meanwhile may have replaced the one this command started with).
    node_id = ident.paired_node_id(current_pairing)
    if node_id is None:
        raise ConnectionError(config.NO_NODE_ID)
    # The whole lookup within its limit, not just each socket operation:
    # wake word capture is queued for exactly the start's stage limits.
    vms, status = await asyncio.wait_for(asyncio.to_thread(
        muse_api.fetch_vms_with_status, current_pairing["access_token"],
        muse_api.api_root(current_pairing.get("api_url_v2", "")),
    ), muse_api.FETCH_TIMEOUT_S)
    if status != 200:
        raise ConnectionError("VM lookup failed; refresh the paired device credentials")
    # By the id a session names it with (muse_api.vm_session_id(): its vm_id, else its URL's first label).
    matches = [vm for vm in vms if muse_api.vm_session_id(vm) == vm_id]
    if len(matches) != 1:
        raise ValueError("--vm-id must exactly match one leased VM")
    vm = matches[0]
    owner = config.pairing_owner(current_pairing)
    session = LinkSession(
        noise_host=server_hosts.noise_host(current_pairing.get("noise_host")),
        vm_id=muse_api.vm_session_id(vm), vm_auth_token=vm["vm_auth_token"], app_id=app_id,
        register_device=False,
        device=DeviceDescription(node_id, "Muse voice", __version__, {}),
        run_command=lambda *unused: {"ok": False, "error": "unsupported command"},
        # This call's audio goes only while its pairing is the saved one: an unpair or a new pairing meanwhile
        # ends it, with nothing more sent to the old owner's Muse.
        owner_guard=lambda: config.pairing_is(owner),
    )
    return session, node_id


def cmd_voice_call(args: argparse.Namespace) -> int:
    import asyncio
    import signal

    from musegadget.voice_audio import LiveAudio, WavAudio
    from musegadget.voice_call import TRANSPORT_READY_TIMEOUT_S, VoiceCall
    from musegadget.wakeword_input import WakeWordBacklogError

    tls.client_context()
    # With video on standard output, everything this command prints goes to stderr.
    report = sys.stderr if args.video_out == "-" else sys.stdout
    if args.live and (args.in_wav or args.out_wav):
        print("Choose --live or both --in-wav and --out-wav.", file=sys.stderr)
        return 2
    if not args.live and not (args.in_wav and args.out_wav):
        print("WAV mode requires --in-wav and --out-wav.", file=sys.stderr)
        return 2
    if args.mic_stats and (args.video_out or args.video_player):
        print("--mic-stats is only available for voice-only calls.", file=sys.stderr)
        return 2
    if ((args.wake_model or args.wake_sensitivity != "default" or args.wake_timeout)
            and not args.wake_word):
        print("Wake-word options require --wake-word.", file=sys.stderr)
        return 2
    if args.events and (args.mic_stats or args.video_out or args.video_player):
        print("--events is only available for voice-only calls without --mic-stats.", file=sys.stderr)
        return 2

    def tell(event, text=None, **fields):
        """One step of the call: the line a person reads, or with --events its JSON record (flushed, since the
        reader is a program on a pipe). The fields are words this command chose, never text from Muse or an error."""
        if args.events:
            print(json.dumps({"event": event, **fields}), file=report, flush=True)
        elif text:
            print(text, file=report)

    pairing = config.load_json(config.PAIRING_FILE)
    if not pairing or not pairing.get("access_token"):
        print("Not paired; run `musegadget pair` first.", file=sys.stderr)
        tell("failed", reason="not_paired")
        return 1
    ident = identity.load_or_create()
    if ident.paired is None:
        # Its tokens are another id's (identity.py): never used under this one.
        print(f"{config.NO_NODE_ID} Run `musegadget pair --force` to pair again.", file=sys.stderr)
        tell("failed", reason="not_paired")
        return 1
    # WebSocket debug logs include the Authorization header. Never enable them
    # for a credentialed call, even when the CLI was invoked with -v.
    logging.getLogger("websockets").setLevel(logging.WARNING)

    async def invoke(audio, source):
        session, node_id = await _vm_session(ident, args.vm_id, args.app_id)
        stop = asyncio.Event()
        connection = asyncio.create_task(session.run(stop))
        try:
            await session.wait_transport_ready(TRANSPORT_READY_TIMEOUT_S)
            tell("connected")
            options = dict(device_id=node_id, thread_id=args.thread_id,
                           half_duplex=not args.full_duplex, mic_threshold=args.mic_threshold,
                           idle_timeout=args.idle_timeout, overall_timeout=args.overall_timeout)
            if video is None:
                if detector is not None:
                    # A false wake opens a call too: one that hears no speech
                    # after the wake word's pre-roll ends. (Video calls keep
                    # their idle timer.)
                    options["speech_timeout"] = WAKE_SPEECH_TIMEOUT
                    options["speech_after_bytes"] = getattr(source, "preroll_bytes", 0)
                call = VoiceCall(session, collect_mic_stats=args.mic_stats, **options)
            else:
                from musegadget.video_call import VideoCall

                call = VideoCall(session, video_output=video, **options)
            calls[:] = [call]  # only the current call; earlier ones are released
            try:
                return await call.run(source, audio, realtime_input=args.live)
            except WakeWordBacklogError:
                # The call failed closed (its audio is never truncated). Live
                # mode listens again only if the call really ended: a failed
                # end-call stops the command, and so does a Ctrl-C that came
                # in while the call was cleaning up.
                if call.cleanup_cancelled:
                    raise asyncio.CancelledError from None
                if not args.live or call.cleanup_error is not None:
                    raise
                return "capture_backlog"
            finally:
                if args.mic_stats:
                    stats = call.mic_stats
                    print(f"Mic: {stats.sent_seconds:.3f} s sent, "
                          f"{stats.muted_seconds:.3f} s muted by threshold ({stats.muted_fraction:.1%}), "
                          f"{stats.below_threshold_frames} frame(s) below threshold.", file=report)
        finally:
            stop.set()
            try:
                await asyncio.wait_for(connection, 3)
            except asyncio.CancelledError:
                # Ctrl-C during teardown still stops the command; live
                # wake-word mode must not go back to listening.
                connection.cancel()
                await asyncio.gather(connection, return_exceptions=True)
                raise
            except Exception:
                connection.cancel()
                await asyncio.gather(connection, return_exceptions=True)

    async def run(audio):
        current = asyncio.current_task()
        loop = asyncio.get_running_loop()
        for signum in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(signum, current.cancel)
        try:
            if detector is None:
                return await invoke(audio, audio.frames())
            from musegadget.wakeword_input import WakeWordInput

            while True:
                listener = WakeWordInput(audio.frames(), detector, realtime=args.live)
                try:
                    tell("listening", "Listening locally for Hey Muse (Ctrl-C to stop).")
                    wait = listener.wait()
                    detected = (await asyncio.wait_for(wait, args.wake_timeout)
                                if args.wake_timeout else await wait)
                    if not detected:
                        return "no_wake_word"
                    tell("wake_word", "Hey Muse detected; starting voice call.")
                    reason = await invoke(audio, listener)
                finally:
                    await listener.aclose()
                if not args.live:
                    return reason
                tell("ended", f"Voice call ended: {reason}; returning to wake-word listening.",
                     reason=reason, listening=True)
        finally:
            for signum in (signal.SIGINT, signal.SIGTERM):
                loop.remove_signal_handler(signum)

    audio = None
    detector = None
    calls = []
    try:
        video = _video_output(args)
    except (OSError, ValueError) as exc:
        print(f"Video output failed: {exc}", file=sys.stderr)
        return 2
    try:
        if args.wake_word:
            from musegadget.wakeword import WakeWordDetector, WakeWordUnavailableError

            try:
                detector = WakeWordDetector(model_path=args.wake_model, sensitivity=args.wake_sensitivity)
            except WakeWordUnavailableError as exc:
                print(f"Wake word unavailable: {exc}", file=sys.stderr)
                tell("failed", reason="wake_word_unavailable")
                return 1
            guard = ("" if video else f", and a call that hears no speech in its first "
                     f"{WAKE_SPEECH_TIMEOUT:g} s ends")
            print("Wake word on. Measured on synthetic voices, it wakes falsely about 0.3 to "
                  "1.4 times an hour (low to high sensitivity); real voices haven't been "
                  f"measured. Each wake starts a call that sends audio to Muse{guard}.",
                  file=sys.stderr)
        audio = LiveAudio() if args.live else WavAudio(args.in_wav, args.out_wav)
        reason = asyncio.run(run(audio))
        tell("ended", f"{'Video' if video else 'Voice'} call ended: {reason}.", reason=reason, listening=False)
        return 0
    except (KeyboardInterrupt, asyncio.CancelledError):
        tell("stopped", f"{'Video' if video else 'Voice'} call stopped.")
        return 130
    except Exception as exc:
        # Exception bodies from network/device libraries may echo credentials
        # or user data. Keep CLI diagnostics limited to the failure class.
        print(f"{'Video' if video else 'Voice'} call failed ({type(exc).__name__}).", file=sys.stderr)
        tell("failed", reason="error", error_type=type(exc).__name__)
        return 1
    finally:
        if detector is not None:
            try:
                detector.close()
            except Exception:
                log.warning("could not close wake-word detector")
        if audio is not None:
            try:
                audio.close()
            except Exception:
                log.warning("could not close audio device or WAV file")
        if video is not None:
            try:
                video.close()
            except Exception:
                log.warning("could not close call video output")
            if calls:  # after closing, so the outputs' last drops are counted
                print(_video_report(calls[-1].summary(), video), file=report)


def _read_control(loop, decide) -> None:
    """Read ``voice-note``'s one control line from standard input and pass its word to ``decide`` on ``loop``:
    ``send`` (or an empty line, for a person at a terminal) is send, anything else and end of input are cancel.

    A daemon thread, not the loop's executor: asyncio.run() waits for its executor's threads at exit, and this one
    may still be blocked on a read nobody will answer."""
    def read() -> None:
        try:
            line = sys.stdin.readline()
            word = "send" if line and line.strip() in ("send", "") else "cancel"
        except Exception:   # no standard input, or it is closed
            word = "cancel"
        try:
            loop.call_soon_threadsafe(decide, word)
        except RuntimeError:   # the loop has ended: the note was decided otherwise
            pass

    import threading

    threading.Thread(target=read, name="voice-note-control", daemon=True).start()


def _read_stop(loop, stop) -> None:
    """Call ``stop`` on ``loop`` once standard input has a line or ends: how ``voice-note --wake-word`` is told to
    stop. A daemon thread, as in _read_control."""
    def read() -> None:
        try:
            sys.stdin.readline()
        except (OSError, ValueError):   # no standard input, or it is closed: that stops it too
            log.debug("no standard input")
        try:
            loop.call_soon_threadsafe(stop)
        except RuntimeError:   # the loop has ended
            pass

    import threading

    threading.Thread(target=read, name="voice-note-stop", daemon=True).start()


def _voice_note_hands_free(args: argparse.Namespace, ident, tell) -> int:
    """``voice-note --wake-word``: listen for "Hey Muse", record what follows and send it as a voice note, then
    listen again, until standard input has a line or ends, or SIGINT or SIGTERM (voice_note_wake.py). A note being
    recorded or sent then is dropped. Each note has its own connection, opened only once there is a note to send,
    so the VM can sleep in between."""
    import asyncio
    import signal

    from musegadget import voice_note, voice_note_wake
    from musegadget.link_client import acknowledgement
    from musegadget.voice_call import TRANSPORT_READY_TIMEOUT_S
    from musegadget.wakeword import WakeWordDetector, WakeWordUnavailableError

    try:
        detector = WakeWordDetector(sensitivity=args.wake_sensitivity or "default")
    except WakeWordUnavailableError as exc:
        print(f"Wake word unavailable: {exc}", file=sys.stderr)
        tell("failed", reason="wake_word_unavailable")
        return 1
    hands = voice_note_wake.HandsFree(
        detector,
        speech_timeout_ms=voice_note.DEFAULT_SPEECH_TIMEOUT_MS if args.speech_timeout_ms is None
        else args.speech_timeout_ms,
        end_silence_ms=voice_note.DEFAULT_END_SILENCE_MS if args.end_silence_ms is None else args.end_silence_ms,
        max_seconds=args.max_seconds)

    async def send(note: bytes) -> dict:
        session, _ = await _vm_session(ident, args.vm_id, None)
        closing = asyncio.Event()
        connection = asyncio.create_task(session.run(closing))
        try:
            await session.wait_transport_ready(TRANSPORT_READY_TIMEOUT_S)
            return acknowledgement(await session.send_voice(
                note, args.session_id, message=args.message,
                device="mcu-wearable" if args.wearable else None))
        finally:
            closing.set()
            await asyncio.wait({connection}, timeout=3)
            connection.cancel()   # nothing, when it has ended
            await asyncio.gather(connection, return_exceptions=True)

    async def run() -> None:
        loop = asyncio.get_running_loop()
        stop = loop.create_future()

        def halt() -> None:
            if not stop.done():
                stop.set_result(None)

        for signum in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(signum, halt)
        blocks: asyncio.Queue = asyncio.Queue()

        def heard(pcm: bytes) -> None:   # the audio thread
            try:
                loop.call_soon_threadsafe(blocks.put_nowait, pcm)
            except RuntimeError:   # the loop has ended
                pass

        microphone = watch = None
        try:
            _read_stop(loop, halt)
            microphone = voice_note.open_microphone(heard)
            watch = asyncio.create_task(_watch_microphone(microphone))
            tell("listening", "Listening for \"Hey Muse\". Press Enter to stop.")
            while True:
                block = asyncio.create_task(blocks.get())
                await asyncio.wait([block, stop, watch], return_when=asyncio.FIRST_COMPLETED)
                if not block.done():
                    block.cancel()
                    await asyncio.gather(block, return_exceptions=True)
                if stop.done():
                    return
                if watch.done():
                    watch.result()   # the microphone stopped: raises
                for event in hands.feed(block.result()):
                    if event[0] == "wake_word":
                        tell("wake_word", "Hey Muse heard; say what you want.")
                    elif event[0] == "ignored":
                        tell("ignored", "No speech followed; nothing sent.")
                        tell("listening", "Listening for \"Hey Muse\".")
                    elif event[0] == "recording":
                        tell("recording", "Recording.")
                    else:
                        pcm = event[1]
                        length = voice_note.seconds(pcm)
                        if length * 1000 < args.min_ms:
                            tell("too_short", "Voice note too short; not sent.")
                        else:
                            tell("sending", f"Sending {length:.1f} s.", seconds=round(length, 1))
                            sending = asyncio.create_task(send(voice_note.wav(pcm)))
                            await asyncio.wait([sending, stop], return_when=asyncio.FIRST_COMPLETED)
                            if not sending.done():
                                sending.cancel()
                                await asyncio.gather(sending, return_exceptions=True)
                                return
                            failure = sending.exception()
                            if failure is not None:
                                # The failure class only: exception bodies may echo credentials or user data.
                                print(f"Voice note failed ({type(failure).__name__}).", file=sys.stderr)
                                tell("failed", reason="error", error_type=type(failure).__name__)
                            else:
                                message_id = sending.result().get("message_id")
                                fields = ({"message_id": message_id} if isinstance(message_id, str)
                                          and voice_note.MESSAGE_ID_RE.fullmatch(message_id) else {})
                                tell("sent", "Sent to your Muse.", **fields)
                        if stop.done():
                            return
                        # What was heard while the note went is not listened to: listen again from now.
                        while not blocks.empty():
                            blocks.get_nowait()
                        hands.reset()
                        tell("listening", "Listening for \"Hey Muse\".")
        finally:
            for signum in (signal.SIGINT, signal.SIGTERM):
                loop.remove_signal_handler(signum)
            if watch is not None and not watch.done():
                watch.cancel()
                await asyncio.gather(watch, return_exceptions=True)
            if microphone is not None:
                try:
                    microphone.abort()
                finally:
                    microphone.close()

    try:
        asyncio.run(run())
        return 0
    except voice_note.NoMicrophone:
        print("No usable microphone: the default one is missing or offers neither 24 kHz nor 48 kHz.",
              file=sys.stderr)
        tell("failed", reason="no_microphone")
        return 1
    except KeyboardInterrupt:
        return 0
    except (OSError, RuntimeError, ValueError) as exc:   # the microphone stopped, say
        print(f"Hands-free voice notes failed ({type(exc).__name__}).", file=sys.stderr)
        tell("failed", reason="error", error_type=type(exc).__name__)
        return 1
    finally:
        hands.close()
        detector.close()


async def _watch_microphone(stream) -> None:
    """Raise OSError once ``stream`` stops (the microphone unplugged, say); never returns otherwise."""
    import asyncio

    from musegadget.voice_note import DEVICE_POLL_S

    while stream.active:
        await asyncio.sleep(DEVICE_POLL_S)
    raise OSError("audio device stopped")


def cmd_voice_note(args: argparse.Namespace) -> int:
    import asyncio
    import signal

    from musegadget import voice_note
    from musegadget.link_client import acknowledgement
    from musegadget.voice_call import TRANSPORT_READY_TIMEOUT_S

    tls.client_context()
    if not args.live:
        print("voice-note records from the microphone; pass --live.", file=sys.stderr)
        return 2
    wake_options = (args.wake_sensitivity, args.speech_timeout_ms, args.end_silence_ms)
    if not args.wake_word and any(option is not None for option in wake_options):
        print("Wake-word options require --wake-word.", file=sys.stderr)
        return 2
    if args.max_seconds is None:
        args.max_seconds = voice_note.DEFAULT_WAKE_SECONDS if args.wake_word else voice_note.DEFAULT_SECONDS

    def tell(event, text=None, **fields):
        """One step of the note: the line a person reads, or with --events its JSON record (flushed, since the
        reader is a program on a pipe). The fields are words, numbers and ids this command chose, never text from
        Muse or an error."""
        if args.events:
            print(json.dumps({"event": event, **fields}), flush=True)
        elif text:
            print(text)

    pairing = config.load_json(config.PAIRING_FILE)
    if not pairing or not pairing.get("access_token"):
        print("Not paired; run `musegadget pair` first.", file=sys.stderr)
        tell("failed", reason="not_paired")
        return 1
    ident = identity.load_or_create()
    if ident.paired is None:
        # Its tokens are another id's (identity.py): never used under this one.
        print(f"{config.NO_NODE_ID} Run `musegadget pair --force` to pair again.", file=sys.stderr)
        tell("failed", reason="not_paired")
        return 1
    # WebSocket debug logs include the Authorization header. Never enable them
    # for a credentialed call, even when the CLI was invoked with -v.
    logging.getLogger("websockets").setLevel(logging.WARNING)
    if args.wake_word:
        return _voice_note_hands_free(args, ident, tell)

    sending = []   # set once the note is on its way: a stop signal then may or may not have been too late

    async def run() -> str:
        loop = asyncio.get_running_loop()
        current = asyncio.current_task()
        decided = loop.create_future()   # "send" or "cancel": the first word wins

        def decide(word):
            if not decided.done():
                decided.set_result(word)

        stop = asyncio.Event()
        connection = None

        async def connect():
            nonlocal connection
            session, _ = await _vm_session(ident, args.vm_id, None)
            connection = asyncio.create_task(session.run(stop))
            await session.wait_transport_ready(TRANSPORT_READY_TIMEOUT_S)
            tell("connected")
            return session

        # Until the note is sent or not, a stop signal cancels it.
        for signum in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(signum, decide, "cancel")
        recorder = connecting = watch = None
        try:
            # Recording starts at once and the connection comes up meanwhile, so a person who speaks as soon as
            # they press loses nothing to the connection's setup. Nothing goes to Muse before the note is sent.
            recorder = voice_note.NoteRecorder(
                args.max_seconds, on_full=lambda: loop.call_soon_threadsafe(decide, "send"))
            tell("recording", "Recording. Press Enter to send it, or type cancel and press Enter.")
            _read_control(loop, decide)
            connecting = asyncio.create_task(connect())
            watch = asyncio.create_task(recorder.watch())
            while not decided.done():
                waiting = [decided, watch] + ([] if connecting.done() else [connecting])
                await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
                for task in (connecting, watch):
                    if task.done() and not task.cancelled() and task.exception() is not None:
                        raise task.exception()   # no connection, or no microphone any more: nothing to send
            pcm = recorder.stop()
            recorder.close()
            length = voice_note.seconds(pcm)
            outcome = ("cancelled" if decided.result() == "cancel"
                       else "too_short" if not pcm or length * 1000 < args.min_ms else "send")
            if outcome != "send":
                # Nothing to send: no connection either, and no `connected` after the outcome.
                connecting.cancel()
                await asyncio.gather(connecting, return_exceptions=True)
                tell(outcome, "Voice note cancelled." if outcome == "cancelled" else "Voice note too short; not sent.")
                return outcome
            note = voice_note.wav(pcm)
            # From here a stop signal stops the command: before the send, nothing went.
            for signum in (signal.SIGINT, signal.SIGTERM):
                loop.add_signal_handler(signum, current.cancel)
            session = await connecting   # so `connected` always comes before `sending`
            sending.append(True)
            tell("sending", f"Sending {length:.1f} s.", seconds=round(length, 1))
            response = acknowledgement(await session.send_voice(
                note, args.session_id, message=args.message,
                device="mcu-wearable" if args.wearable else None))
            message_id = response.get("message_id")
            fields = ({"message_id": message_id}
                      if isinstance(message_id, str) and voice_note.MESSAGE_ID_RE.fullmatch(message_id) else {})
            tell("sent", "Sent to your Muse.", **fields)
            return "sent"
        finally:
            for signum in (signal.SIGINT, signal.SIGTERM):
                loop.remove_signal_handler(signum)
            if recorder is not None:
                recorder.close()
            for task in (watch, connecting):
                if task is not None and not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
            stop.set()
            if connection is not None:
                try:
                    await asyncio.wait_for(connection, 3)
                except BaseException:
                    connection.cancel()
                    await asyncio.gather(connection, return_exceptions=True)

    try:
        asyncio.run(run())
        return 0
    except voice_note.NoMicrophone:
        print("No usable microphone: the default one is missing or offers neither 24 kHz nor 48 kHz.",
              file=sys.stderr)
        tell("failed", reason="no_microphone")
        return 1
    except (KeyboardInterrupt, asyncio.CancelledError):
        if not sending:   # nothing went
            tell("cancelled", "Voice note cancelled.")
            return 0
        print("Voice note stopped while sending; it may or may not have reached your Muse.", file=sys.stderr)
        tell("failed", reason="error", error_type="CancelledError")
        return 1
    except Exception as exc:
        # Exception bodies from network/device libraries may echo credentials
        # or user data. Keep CLI diagnostics limited to the failure class.
        print(f"Voice note failed ({type(exc).__name__}).", file=sys.stderr)
        tell("failed", reason="error", error_type=type(exc).__name__)
        return 1


def _note_seconds(value: str) -> float:
    from musegadget.voice_note import MAX_SECONDS, MIN_SECONDS

    try:
        seconds = float(value)
    except ValueError:
        seconds = 0.0
    if not MIN_SECONDS <= seconds <= MAX_SECONDS:   # NaN is outside too
        raise argparse.ArgumentTypeError(f"must be seconds from {MIN_SECONDS:g} to {MAX_SECONDS:g}")
    return seconds


def _note_min_ms(value: str) -> int:
    from musegadget.voice_note import MAX_MIN_MS

    try:
        ms = int(value)
    except ValueError:
        ms = -1
    if not 0 <= ms <= MAX_MIN_MS:
        raise argparse.ArgumentTypeError(f"must be a whole number of milliseconds from 0 to {MAX_MIN_MS}")
    return ms


def _ms_between(low: int, high: int):
    def parse(value: str) -> int:
        try:
            ms = int(value)
        except ValueError:
            ms = low - 1
        if not low <= ms <= high:
            raise argparse.ArgumentTypeError(f"must be a whole number of milliseconds from {low} to {high}")
        return ms
    return parse


def _note_message(value: str) -> str:
    from musegadget.voice_note import MAX_MESSAGE_CHARS, one_line

    if len(value) > MAX_MESSAGE_CHARS or not one_line(value):
        raise argparse.ArgumentTypeError(f"must be one line of at most {MAX_MESSAGE_CHARS} characters")
    return value


def _session_id(value: str) -> str:
    import re

    if not re.fullmatch(r"[A-Za-z0-9-]{1,64}", value):
        raise argparse.ArgumentTypeError("must be 1 to 64 letters, digits and dashes")
    return value


def _video_report(stats: dict, video) -> str:
    if not stats["frames"]:
        return "Video: Muse sent no video on this call."
    text = ("Video: {frames} frame(s) ({size}), {fps} fps, {kbit_per_s} kbit/s over {transport}, "
            "{dropped} dropped.").format(dropped=video.dropped, **stats)
    if stats["stopped"]:
        text += " The video output stopped part-way; the call went on with audio."
    elif getattr(video, "failed", None):
        text += " One video output stopped part-way."
    return text


def _video_output(args: argparse.Namespace):
    """The call's video outputs, or None for a voice-only call."""
    import os
    import shlex
    from pathlib import Path

    from musegadget.voice_video import VideoOutputs, VideoPlayer, VideoStream, player_command

    if not (args.video_out or args.video_player):
        return None
    from musegadget.rtc.opus import OpusUnavailable, ensure_available

    try:
        ensure_available()
    except OpusUnavailable as exc:
        raise ValueError(str(exc)) from None
    outputs = []
    try:
        if args.video_out == "-":
            if sys.stdout.isatty():
                raise ValueError("--video-out - writes video data; redirect standard output")
            # A private descriptor: the writer thread never holds sys.stdout's lock.
            outputs.append(VideoStream(os.dup(sys.stdout.fileno()), close_fd=True))
        elif args.video_out:
            target = Path(args.video_out)
            for wav in filter(None, (args.in_wav, args.out_wav)):
                if (target.resolve() == Path(wav).resolve()
                        or (target.exists() and Path(wav).exists() and target.samefile(wav))):
                    raise ValueError("--video-out must not be a WAV path")
            fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            outputs.append(VideoStream(fd, close_fd=True))
        if args.video_player:
            command = (player_command(args.video_player) if args.video_player in ("auto", "mpv", "ffplay")
                       else shlex.split(args.video_player))
            if not command:
                raise ValueError("the video player command is empty")
            outputs.append(VideoPlayer(command))
    except BaseException:
        VideoOutputs(outputs).close()
        raise
    return VideoOutputs(outputs) if outputs else None


def cmd_info(args: argparse.Namespace) -> int:
    ident = identity.load_or_create()
    pairing = config.load_json(config.PAIRING_FILE)
    try:
        token = config.sdk_token()
        sdk_token, hint = config.sdk_token_fingerprint(token), config.sdk_token_hint(token)
    except ValueError:
        sdk_token = hint = "not valid"
    paired_with = (pairing or {}).get("sdk_token_hint")
    problem = None if pairing is None else config.pairing_problem(pairing)
    print(f"version:   {__version__}")
    print(f"node id:   {ident.node_id}{'' if pairing and problem is None else ' (when paired)'}")
    print(f"BLE name:  {ident.ble_name}")
    print(f"SDK token: {sdk_token}")
    if pairing is None:
        if config.held_pairing() is not None:
            print("paired:    no. The Muse refused the device token after a token rotation was cut short; "
                  "run `musegadget pair` to set up again.")
        else:
            print("paired:    no")
    elif problem is not None:
        print(f"paired:    no. {problem} Run `musegadget pair --force` to pair again.")
    elif paired_with is not None and paired_with != hint:
        print("paired:    yes, with another SDK token; run `musegadget pair --force` to use this one")
    else:
        print("paired:    yes")
    return 0


def cmd_unpair(args: argparse.Namespace) -> int:
    config.forget_owner()
    print("Pairing and the owner's data removed. The device identity is kept.")
    return 0


def cmd_doctor(args: argparse.Namespace) -> int:
    print(f"Muse Gadget doctor (version {__version__})")
    results: tuple[doctor.CheckResult, ...] = doctor.run_checks()
    for result in results:
        print(doctor.format_check(result))
    return 1 if any(result["status"] == "FAIL" for result in results) else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="musegadget")
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    pair_parser = sub.add_parser("pair", help="open Bluetooth setup so the Muse app can pair")
    pair_parser.add_argument("--timeout", type=int, default=SETUP_WINDOW_S,
                             help="seconds to keep setup open (default: %(default)s)")
    pair_parser.add_argument("--force", action="store_true", help="pair even if already paired")
    pair_parser.add_argument("--events", action="store_true",
                             help="print setup's steps as JSON lines, for a program that runs this command")
    pair_parser.set_defaults(func=cmd_pair)

    run = sub.add_parser("run", help="stay connected to the Muse and serve its commands")
    run.add_argument(
        "--run-as",
        default=os.environ.get("MUSEGADGET_RUN_AS") or os.environ.get("SUDO_USER"),
        help="account whose permissions commands run with (default: the account that ran sudo)",
    )
    run.set_defaults(func=cmd_run)

    send = sub.add_parser("send-user-msg", help="send a message to your Muse from this device")
    send.add_argument("message", nargs="+", help="the message, or - to read it from stdin")
    send.add_argument("--session-id",
                     help="send to this side chat (a new id starts one) instead of the main chat")
    send.add_argument("--wait", type=_wait_seconds, metavar="SECONDS",
                     help="wait up to this long (1 to 600) for Muse's answer and print it")
    send.add_argument("--image", metavar="FILE",
                     help="attach a JPEG, PNG, GIF or WebP picture of at most 2 MiB for Muse to look at")
    send.set_defaults(func=cmd_send_user_msg)

    chat = sub.add_parser("chat", help="chat with your Muse through the running service")
    chat.add_argument("--session-id", help="use this side chat instead of the main chat")
    chat.set_defaults(func=cmd_chat)

    from musegadget.link_client import validate_app_id
    from musegadget.voice_call import positive_seconds

    voice = sub.add_parser("voice-call", help="start a realtime Muse voice call (may replace another call)")
    voice.add_argument("--vm-id", required=True, help="exact leased VM ID; does not change defaults")
    voice.add_argument("--app-id", type=validate_app_id, default="hatch-web",
                       help="connection app identity: positive int64 or %(default)s")
    voice.add_argument("--in-wav", help="PCM16LE mono 24 kHz input WAV")
    voice.add_argument("--out-wav", help="write played reply audio to this WAV")
    voice.add_argument("--live", action="store_true", help="use microphone and speaker (requires [voice])")
    voice.add_argument("--full-duplex", action="store_true", help="disable speaker mic gating; use headphones")
    voice.add_argument("--mic-threshold", type=int, default=0,
                       help="optional RMS mic gate, 0 disables it (range 0–32767)")
    voice.add_argument("--mic-stats", action="store_true",
                       help="report how much input --mic-threshold muted after each voice-only call")
    voice.add_argument("--idle-timeout", type=positive_seconds, default=45,
                       help="hang up after this many inactive seconds (default: %(default)s)")
    voice.add_argument("--overall-timeout", type=positive_seconds, default=300,
                       help="maximum call seconds (default: %(default)s)")
    voice.add_argument("--wake-word", action=argparse.BooleanOptionalAction, default=False,
                       help="listen locally for Hey Muse before a call; off by default")
    voice.add_argument("--wake-model", help="alternative wake-word model with the bundled model's contract")
    voice.add_argument("--wake-sensitivity", choices=("low", "default", "high"), default="default",
                       help="wake-word sensitivity: low (fewest false wakes), default or high "
                            "(easiest to trigger); default: %(default)s")
    voice.add_argument("--wake-timeout", type=positive_seconds,
                       help="optional maximum seconds waiting for a wake word")
    voice.add_argument("--thread-id", help="target thread, otherwise the primary thread")
    voice.add_argument("--events", action="store_true",
                       help="print the call's steps as JSON lines on standard output, for a program that runs "
                            "this command (voice-only calls)")
    voice.add_argument("--video-out", metavar="FILE",
                       help="make a video call and write Muse's video as H.264 to FILE (- for standard output)")
    voice.add_argument("--video-player", nargs="?", const="auto", metavar="PLAYER",
                       help="make a video call and show Muse's video: auto (the default), mpv, ffplay, "
                            "or a command that reads raw H.264 on standard input")
    voice.set_defaults(func=cmd_voice_call)

    from musegadget import voice_note as notes
    from musegadget.voice_note import DEFAULT_MIN_MS, DEFAULT_SECONDS

    note = sub.add_parser(
        "voice-note", help="record a voice note and send it to your Muse (push to talk)",
        description="Records until standard input says what to do: a line `send` (or an empty line) sends the "
                    "note, `cancel`, any other line, the end of input or Ctrl-C sends nothing. Reaching "
                    "--max-seconds sends it.")
    note.add_argument("--vm-id", required=True, help="exact leased VM ID; does not change defaults")
    note.add_argument("--live", action="store_true",
                      help="record from the default microphone (requires [voice]); the only mode for now")
    note.add_argument("--events", action="store_true",
                      help="print the note's steps as JSON lines on standard output, for a program that runs "
                           "this command")
    note.add_argument("--session-id", type=_session_id,
                      help="send to this side chat (a new id starts one) instead of the main chat")
    note.add_argument("--max-seconds", type=_note_seconds,
                      help=f"stop recording and send after this many seconds, 1 to 40 (default: {DEFAULT_SECONDS:g}; "
                           "with --wake-word, the speech after the pre-roll, default "
                           f"{notes.DEFAULT_WAKE_SECONDS:g})")
    note.add_argument("--min-ms", type=_note_min_ms, default=DEFAULT_MIN_MS,
                      help="send nothing if the note is shorter than this many milliseconds, 0 to 5000 "
                           "(default: %(default)s)")
    note.add_argument("--wearable", action="store_true",
                      help="ask Muse for short plain sentences, as for a wearable")
    note.add_argument("--message", type=_note_message, default="",
                      help="text sent with the audio, such as the language it is spoken in (one line, at most 500 "
                           "characters)")
    note.add_argument("--wake-word", action="store_true",
                      help="hands-free: listen for \"Hey Muse\", send what is said after it as a voice note, and "
                           "listen again, until standard input has a line or ends (requires the wake-word library)")
    note.add_argument("--wake-sensitivity", choices=notes.WAKE_SENSITIVITIES,
                      help="with --wake-word: low (fewest false wakes), default or high")
    note.add_argument("--speech-timeout-ms",
                      type=_ms_between(notes.MIN_SPEECH_TIMEOUT_MS, notes.MAX_SPEECH_TIMEOUT_MS),
                      help="with --wake-word: a wake that no speech follows within this many milliseconds sends "
                           f"nothing, 100 to 10000 (default: {notes.DEFAULT_SPEECH_TIMEOUT_MS})")
    note.add_argument("--end-silence-ms",
                      type=_ms_between(notes.MIN_END_SILENCE_MS, notes.MAX_END_SILENCE_MS),
                      help="with --wake-word: this many milliseconds without speech end the note, 100 to 5000 "
                           f"(default: {notes.DEFAULT_END_SILENCE_MS})")
    note.set_defaults(func=cmd_voice_note)

    sub.add_parser("info", help="show device identity").set_defaults(func=cmd_info)
    sub.add_parser("unpair", help="forget the saved pairing").set_defaults(func=cmd_unpair)
    sub.add_parser("doctor", help="check setup and suggest troubleshooting steps").set_defaults(func=cmd_doctor)

    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        return args.func(args)
    except tls.TrustStoreError as exc:
        print(exc, file=sys.stderr)
        return EXIT_TRUST_STORE
    except PermissionError as exc:
        # The state directory is root-only on an installed device.
        print(f"Can't access {exc.filename or config.state_dir()}; run this with sudo.",
              file=sys.stderr)
        return 1
