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

"""The local socket's ``pairing`` and ``pair``: the service says whether the device is paired, and runs ``pair``
for a client that can read nothing of the pairing.

The command here is a stand-in script: no Bluetooth, network or pairing.
"""

from __future__ import annotations

import asyncio
import json
import subprocess
import sys

import pytest

from musegadget import config
from musegadget.service import pair_arguments, pair_event

from test_service import ask, run_with_socket

# Stands in for `musegadget pair --events`: opens setup, then does what its first argument names.
FAKE_COMMAND = r"""
import json, signal, sys, time

def say(**event):
    print(json.dumps(event), flush=True)

mode = sys.argv[1]
if mode == "paired_already":
    say(event="ended", outcome="already_paired")
    sys.exit(1)
if mode == "no_bluetooth":
    say(event="ended", outcome="bluetooth_unavailable")
    sys.exit(1)
say(event="open", ble_name="MuseGadgetABCDEF", timeout_s=600)
if mode == "pairs":
    say(event="ended", outcome="paired")
    sys.exit(0)
if mode == "noisy":
    print("Setup open for 10 minutes.")
    print(json.dumps(["not", "an", "object"]))
    print(json.dumps({"event": "made_up"}))
    say(event="open", ble_name="a name; rm -rf /", timeout_s=600)
    say(event="open", ble_name="MuseGadgetABCDEF", timeout_s="600")
    say(event="ended", outcome="made_up")
    say(event="ended", outcome="window_closed", detail="synthetic detail", access_token="never")
    sys.exit(1)
if mode == "deaf":
    signal.signal(signal.SIGINT, signal.SIG_IGN)
try:
    time.sleep(60)
except KeyboardInterrupt:
    say(event="ended", outcome="window_closed")
    sys.exit(1)
"""

OPEN = {"type": "pair_event", "event": {"event": "open", "ble_name": "MuseGadgetABCDEF", "timeout_s": 600}}


@pytest.fixture
def state(tmp_path, monkeypatch):
    monkeypatch.setenv(config.STATE_DIR_ENV, str(tmp_path))
    return tmp_path


def with_pair(monkeypatch, check, mode="waits") -> list:
    """Run ``check(service, path)`` with local pairing on and the stand-in command. Returns the arguments of each
    setup the service started."""
    monkeypatch.setenv(config.LOCAL_PAIR_ENV, "1")
    started = []

    async def scenario(service, path):
        def start(arguments):
            started.append(arguments)
            return subprocess.Popen([sys.executable, "-c", FAKE_COMMAND, mode],
                                    stdin=subprocess.DEVNULL, stdout=subprocess.PIPE)

        service._start_pair = start
        await check(service, path)

    run_with_socket(scenario)
    return started


async def pair(path, **options):
    reader, writer = await asyncio.open_unix_connection(str(path))
    writer.write(json.dumps({"op": "pair", **options}).encode() + b"\n")
    await writer.drain()
    return reader, writer


async def record(reader) -> dict:
    return json.loads(await asyncio.wait_for(reader.readline(), 10))


async def records(reader) -> list:
    """Every record up to the end of the stream."""
    found = []
    while True:
        line = await asyncio.wait_for(reader.readline(), 15)
        if not line:
            return found
        found.append(json.loads(line))


async def closed(service) -> None:
    for _ in range(300):
        if not service._pairing:
            return
        await asyncio.sleep(0.05)
    pytest.fail("setup stayed open")


# ---------------------------------------------------------------- pairing (the state)

def test_an_unpaired_device_says_so_and_names_itself(state, monkeypatch):
    monkeypatch.delenv(config.LOCAL_PAIR_ENV, raising=False)

    async def check(service, path):
        assert await ask(path, b'{"op": "pairing"}\n') == {
            "ok": True, "paired": False, "needs_force": False, "ble_name": service.identity.ble_name,
            "can_pair": False, "pairing": False, "asleep": False, "can_wake": True,
        }

    run_with_socket(check)


def test_a_paired_device_says_so_and_nothing_of_the_pairing(state, monkeypatch):
    monkeypatch.setenv(config.LOCAL_PAIR_ENV, "1")

    async def check(service, path):
        node_id = service.identity.setup_node_id
        (state / config.PAIRING_FILE).write_text(json.dumps({
            "access_token": "secret-access", "refresh_token": "secret-refresh", "node_id": node_id,
            "username": "someone",
        }))
        reply = await ask(path, b'{"op": "pairing"}\n')
        assert reply == {"ok": True, "paired": True, "needs_force": False, "ble_name": service.identity.ble_name,
                         "can_pair": True, "pairing": False, "asleep": False, "can_wake": True}

    run_with_socket(check)


def test_a_vm_found_asleep_says_so_and_whether_this_device_can_wake_it(state):
    async def check(service, path):
        service._vm_asleep = True
        service._wake_refused = True
        reply = await ask(path, b'{"op": "pairing"}\n')
        assert (reply["asleep"], reply["can_wake"]) == (True, False)
        service._wake_refused = False
        reply = await ask(path, b'{"op": "pairing"}\n')
        assert (reply["asleep"], reply["can_wake"]) == (True, True)

    run_with_socket(check)


def test_a_broken_pairing_is_not_paired_and_needs_force(state):
    (state / config.PAIRING_FILE).write_text('{"access_token": "only-this"}')

    async def check(service, path):
        reply = await ask(path, b'{"op": "pairing"}\n')
        assert (reply["paired"], reply["needs_force"]) == (False, True)

    run_with_socket(check)


# ---------------------------------------------------------------- pair (setup)

def test_pairing_is_off_unless_the_service_was_told(state, monkeypatch):
    monkeypatch.delenv(config.LOCAL_PAIR_ENV, raising=False)

    async def check(service, path):
        service._start_pair = lambda arguments: pytest.fail("no setup may open")
        reply = await ask(path, b'{"op": "pair"}\n')
        assert reply["type"] == "error" and config.LOCAL_PAIR_ENV in reply["error"]
        assert not service._pairing

    run_with_socket(check)


def test_setup_passes_on_its_events_and_exit_status(state, monkeypatch):
    async def check(service, path):
        reader, writer = await pair(path, timeout=120)
        assert await records(reader) == [
            {"type": "ready"},
            OPEN,
            {"type": "pair_event", "event": {"event": "ended", "outcome": "paired"}},
            {"type": "ended", "exit_code": 0},
        ]
        writer.close()
        assert not service._pairing

    # Only how long setup stays open; never --force.
    assert with_pair(monkeypatch, check, "pairs") == [["pair", "--events", "--timeout=120"]]


def test_a_paired_device_is_refused_by_the_command(state, monkeypatch):
    async def check(service, path):
        reader, writer = await pair(path)
        assert await records(reader) == [
            {"type": "ready"},
            {"type": "pair_event", "event": {"event": "ended", "outcome": "already_paired"}},
            {"type": "ended", "exit_code": 1},
        ]
        writer.close()

    assert with_pair(monkeypatch, check, "paired_already") == [["pair", "--events"]]


def test_only_the_commands_events_reach_the_client(state, monkeypatch):
    async def check(service, path):
        reader, writer = await pair(path)
        assert await records(reader) == [
            {"type": "ready"},
            OPEN,
            # Known events and outcomes only, a name that is a name, and no other field.
            {"type": "pair_event", "event": {"event": "ended", "outcome": "window_closed"}},
            {"type": "ended", "exit_code": 1},
        ]
        writer.close()

    with_pair(monkeypatch, check, "noisy")


def test_closing_the_connection_closes_setup(state, monkeypatch):
    async def check(service, path):
        reader, writer = await pair(path)
        assert await record(reader) == {"type": "ready"}
        assert await record(reader) == OPEN
        assert (await ask(path, b'{"op": "pairing"}\n'))["pairing"] is True
        writer.close()
        await closed(service)
        assert (await ask(path, b'{"op": "pairing"}\n'))["pairing"] is False

    with_pair(monkeypatch, check)


def test_sending_anything_more_closes_setup_and_still_gets_its_end(state, monkeypatch):
    async def check(service, path):
        reader, writer = await pair(path)
        assert await record(reader) == {"type": "ready"}
        assert await record(reader) == OPEN
        writer.write(b"\n")
        await writer.drain()
        assert await records(reader) == [
            {"type": "pair_event", "event": {"event": "ended", "outcome": "window_closed"}},
            {"type": "ended", "exit_code": 1},
        ]
        writer.close()
        assert not service._pairing

    with_pair(monkeypatch, check)


def test_one_setup_at_a_time(state, monkeypatch):
    async def check(service, path):
        reader, writer = await pair(path)
        assert await record(reader) == {"type": "ready"}
        assert await ask(path, b'{"op": "pair"}\n') == {"type": "error", "error": "setup is already open"}
        writer.close()
        await closed(service)
        again, writer = await pair(path)
        assert await record(again) == {"type": "ready"}
        writer.close()
        await closed(service)

    assert len(with_pair(monkeypatch, check)) == 2


def test_a_command_that_ignores_the_request_to_stop_is_killed(state, monkeypatch):
    monkeypatch.setattr("musegadget.service.PAIR_STOP_S", 0.3)

    async def check(service, path):
        reader, writer = await pair(path)
        assert await record(reader) == {"type": "ready"}
        assert await record(reader) == OPEN
        writer.write(b"\n")
        await writer.drain()
        assert (await records(reader))[-1] == {"type": "ended", "exit_code": -9}
        writer.close()

    with_pair(monkeypatch, check, "deaf")


def test_stopping_the_service_closes_setup(state, monkeypatch):
    async def check(service, path):
        reader, writer = await pair(path)
        assert await record(reader) == {"type": "ready"}
        assert await record(reader) == OPEN
        service.stop()
        assert (await records(reader))[-1] == {"type": "ended", "exit_code": 1}
        writer.close()

    with_pair(monkeypatch, check)


@pytest.mark.parametrize("request_, named", [
    ({"force": True}, "'force'"),
    ({"timeout": 5}, "timeout"),
    ({"timeout": 100000}, "timeout"),
    ({"timeout": True}, "timeout"),
    ({"timeout": "600"}, "timeout"),
    ({"timeout": 60.5}, "timeout"),
    ({"timeout": 600, "sdk_token": "x"}, "'sdk_token'"),
])
def test_a_request_can_only_choose_how_long_setup_stays_open(state, monkeypatch, request_, named):
    with pytest.raises(ValueError, match=named):
        pair_arguments({"op": "pair", **request_})

    async def check(service, path):
        service._start_pair = lambda arguments: pytest.fail("no setup may open")
        reply = await ask(path, json.dumps({"op": "pair", **request_}).encode() + b"\n")
        assert reply["type"] == "error" and named in reply["error"]
        assert not service._pairing

    monkeypatch.setenv(config.LOCAL_PAIR_ENV, "1")
    run_with_socket(check)


def test_pair_arguments_never_force():
    assert pair_arguments({"op": "pair"}) == ["pair", "--events"]
    assert pair_arguments({"op": "pair", "timeout": 30}) == ["pair", "--events", "--timeout=30"]
    assert pair_arguments({"op": "pair", "timeout": 1800}) == ["pair", "--events", "--timeout=1800"]


@pytest.mark.parametrize("line, event", [
    (b'{"event": "open", "ble_name": "MuseGadgetABCDEF", "timeout_s": 600}',
     {"event": "open", "ble_name": "MuseGadgetABCDEF", "timeout_s": 600}),
    (b'{"event": "open", "ble_name": "MuseGadgetABCDEF", "timeout_s": true}', None),
    (b'{"event": "open", "ble_name": "MuseGadgetABCDEF", "timeout_s": 0}', None),
    (b'{"event": "open", "ble_name": "", "timeout_s": 600}', None),
    (b'{"event": "open", "timeout_s": 600}', None),
    (b'{"event": "ended", "outcome": "paired", "extra": 1}', {"event": "ended", "outcome": "paired"}),
    (b'{"event": "ended", "outcome": "bluetooth_unavailable"}', {"event": "ended", "outcome": "bluetooth_unavailable"}),
    (b'{"event": "ended", "outcome": ["paired"]}', None),
    (b'{"event": "ended"}', None),
    (b'not json', None),
    (b'"open"', None),
])
def test_pair_event_keeps_only_what_the_command_defines(line, event):
    assert pair_event(line) == event
