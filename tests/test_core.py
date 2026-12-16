"""Tests for gvret_to_mf4.core. Run from the repo root: python -m pytest"""
import math

import cantools
import pytest
from asammdf import MDF

from gvret_to_mf4.core import channel_conversion, convert_gvret_to_mf4

# temp: 0.5 C per bit, raw -128 labelled "invalid"; state: an enum; volts: scaled, no value table
DBC = '''VERSION ""
BU_: ECU
BO_ 256 STATUS: 3 ECU
 SG_ temp : 0|8@1- (0.5,0) [-63.5|63.5] "C" Vector__XXX
 SG_ state : 8|8@1+ (1,0) [0|255] "" Vector__XXX
 SG_ volts : 16|8@1+ (0.1,0) [0|25.5] "V" Vector__XXX
VAL_ 256 temp -128 "invalid" ;
VAL_ 256 state 0 "IDLE" 1 "RUN" ;
'''

HEADER = "Time Stamp,ID,Extended,Dir,Bus,LEN,D1,D2,D3,D4,D5,D6,D7,D8\n"


@pytest.fixture
def dbc_path(tmp_path):
    path = tmp_path / "test.dbc"
    path.write_text(DBC)
    return path


def test_channel_conversion_carries_scaling_and_value_table(dbc_path):
    signals = {s.name: s for s in cantools.database.load_file(dbc_path).messages[0].signals}
    assert channel_conversion(signals["temp"]) == {"default_addr": {"a": 0.5, "b": 0.0},
                                                    "val_0": -128, "text_0": b"invalid"}
    assert channel_conversion(signals["state"]) == {"default_addr": {"a": 1.0, "b": 0.0},
                                                     "val_0": 0, "text_0": b"IDLE", "val_1": 1, "text_1": b"RUN"}
    assert channel_conversion(signals["volts"]) == {"a": 0.1, "b": 0.0}


def test_enums_read_as_names_and_an_invalid_code_as_nan(tmp_path, dbc_path):
    log, mf4 = tmp_path / "log.csv", tmp_path / "log.mf4"
    # temp raw 50 (25 C) then raw 0x80 (invalid); state RUN then IDLE; volts raw 120 (12 V)
    log.write_text(HEADER + "1000,00000100,false,Rx,0,3,32,01,78,,,,,\n"
                            "2000,00000100,false,Rx,0,3,80,00,78,,,,,\n")

    convert_gvret_to_mf4(str(log), str(mf4), str(dbc_path), time_unit="us")

    with MDF(str(mf4)) as mdf:
        temp, state, volts = (mdf.get(name) for name in ("temp", "state", "volts"))
        raw_temp = mdf.get("temp", raw=True).samples
    assert temp.samples[0] == 25.0 and math.isnan(temp.samples[1]) and temp.unit == "C"
    assert list(raw_temp) == [50, -128]
    assert list(state.samples) == [b"RUN", b"IDLE"]
    assert volts.samples == pytest.approx([12.0, 12.0])
