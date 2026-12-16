"""Tests for gvret_to_mf4.core. Run from the repo root: python -m pytest"""
import math

import cantools
import pytest
from asammdf import MDF

from gvret_to_mf4.core import convert_gvret_to_mf4, invalid_values

# temp: signed 8 bits, 0.5 C per bit, raw -128 labelled "invalid"; state: a value table without one
DBC = '''VERSION ""
BU_: ECU
BO_ 256 THERMAL: 2 ECU
 SG_ temp : 0|8@1- (0.5,0) [-63.5|63.5] "C" Vector__XXX
 SG_ state : 8|8@1+ (1,0) [0|255] "" Vector__XXX
VAL_ 256 temp -128 "invalid" ;
VAL_ 256 state 0 "IDLE" 1 "RUN" ;
'''

HEADER = "Time Stamp,ID,Extended,Dir,Bus,LEN,D1,D2,D3,D4,D5,D6,D7,D8\n"


@pytest.fixture
def dbc_path(tmp_path):
    path = tmp_path / "test.dbc"
    path.write_text(DBC)
    return path


def test_invalid_values_maps_each_invalid_code_to_its_physical_value(dbc_path):
    db = cantools.database.load_file(dbc_path)
    assert invalid_values(db) == {256: {"temp": -64.0}}


def test_an_invalid_code_converts_to_nan_and_values_stay_numbers(tmp_path, dbc_path):
    log, mf4 = tmp_path / "log.csv", tmp_path / "log.mf4"
    # temp raw 50 (25 C), then raw 0x80 = -128 (invalid); state RUN in both
    log.write_text(HEADER + "1000,00000100,false,Rx,0,2,32,01,,,,,,\n"
                            "2000,00000100,false,Rx,0,2,80,01,,,,,,\n")

    convert_gvret_to_mf4(str(log), str(mf4), str(dbc_path), time_unit="us")

    with MDF(str(mf4)) as mdf:
        temp, state = mdf.get("temp").samples, mdf.get("state").samples
    assert temp[0] == 25.0 and math.isnan(temp[1])
    assert list(state) == [1, 1]
