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

"""``pair --events``: setup's steps as JSON lines for the program that runs the command."""

from __future__ import annotations

import json

from musegadget import cli, config
from musegadget import pair as pair_module
from musegadget.ble_setup import BluetoothUnavailable

from test_pair import CompletingController, SilentController, state  # noqa: F401  (state is a fixture)


def events(capsys) -> list:
    return [json.loads(line) for line in capsys.readouterr().out.splitlines()]


def test_completed_setup_tells_its_name_and_that_it_paired(state, monkeypatch, capsys):  # noqa: F811
    monkeypatch.setattr(pair_module, "SetupController", CompletingController)

    assert cli.main(["pair", "--events", "--timeout", "120"]) == 0
    assert events(capsys) == [
        {"event": "open", "ble_name": "MuseGadgetABCDEF", "timeout_s": 120},
        {"event": "ended", "outcome": "paired"},
    ]


def test_a_window_that_closes_unpaired_tells_so(state, monkeypatch, capsys):  # noqa: F811
    monkeypatch.setattr(pair_module, "SetupController", SilentController)

    assert cli.main(["pair", "--events", "--timeout", "60"]) == 1
    assert events(capsys) == [
        {"event": "open", "ble_name": "MuseGadgetABCDEF", "timeout_s": 60},
        {"event": "ended", "outcome": "window_closed"},
    ]


def test_a_paired_device_ends_before_setup_opens(state, monkeypatch, capsys):  # noqa: F811
    (state / config.PAIRING_FILE).write_text('{"access_token": "kept"}')
    monkeypatch.setattr(pair_module, "SetupController", CompletingController)

    assert cli.main(["pair", "--events"]) == 1
    output = capsys.readouterr()
    assert [json.loads(line) for line in output.out.splitlines()] == [{"event": "ended", "outcome": "already_paired"}]
    # What a person reads still goes to standard error, so the events stay the only thing on standard output.
    assert output.err == "Already paired. Run `musegadget unpair` first, or pass --force.\n"


def test_an_invalid_sdk_token_ends_before_setup_opens(state, monkeypatch, capsys):  # noqa: F811
    monkeypatch.setenv(config.SDK_TOKEN_ENV, "not-a-token")

    assert cli.main(["pair", "--events"]) == 1
    assert events(capsys) == [{"event": "ended", "outcome": "invalid_sdk_token"}]


def test_bluetooth_that_wont_turn_on_is_an_outcome(state, monkeypatch, capsys):  # noqa: F811
    def no_bluetooth(**kwargs):
        raise BluetoothUnavailable("Bluetooth is turned off (rfkill soft block): run `rfkill unblock bluetooth` "
                                   "as root and pair again.")

    monkeypatch.setattr(cli, "pair", no_bluetooth)

    assert cli.main(["pair", "--events"]) == 1
    output = capsys.readouterr()
    assert [json.loads(line) for line in output.out.splitlines()] == [
        {"event": "ended", "outcome": "bluetooth_unavailable"}]
    assert "rfkill" in output.err


def test_without_events_nothing_changes(state, monkeypatch, capsys):  # noqa: F811
    monkeypatch.setattr(pair_module, "SetupController", CompletingController)

    assert cli.main(["pair", "--timeout", "120"]) == 0
    assert capsys.readouterr().out == ("Setup open for 2 minutes. In the Muse app, add a device\n"
                                       "and choose MuseGadgetABCDEF.\nPaired.\n")
