# GVRET_to_mf4

This repository provides a Python script for converting CAN bus GVRET CSV log files (SavvyCAN) to MF4 format (compatible with asammdf).

## CAN Logging Workflow

- [SavvyCAN](https://github.com/collin80/SavvyCAN) is an open-source, free CAN logging software compatible with socketcan, Vector, PeakCAN, and TinyCAN interfaces.
- SavvyCAN is great for real-time logging, but lacks great UI for debugging large logs with many signals. This is where [asammdfgui](https://www.csselectronics.com/pages/asammdf-gui-api-mdf4-mf4) shines.
- This library converts SavvyCAN GVRET CSV logs to asammdfgui-compatible MF4 files.

## Usage
Clone and install dependencies:
   ```bash
   pip install -r requirements.txt
   ```


## Example (as a module)
> **Note:** Most GVRET logs use microseconds (`us`) for timestamps.
```python
from gvret_to_mf4 import convert_gvret_to_mf4

convert_gvret_to_mf4(
   input_file="input.gvret",
   output_file="output.mf4",
   dbc_path="dbc_file.dbc",
   time_unit="us"  # or "s", "ms" as appropriate
)
```

## Example (from the command line)
```bash
python -m gvret_to_mf4 input.gvret output.mf4 dbc_file.dbc --time_unit us
```

## Scaling and value tables
Each channel stores the raw CAN values plus a conversion taken from the DBC: scale, offset, unit, and the value table (`VAL_`) entries as text.
- asammdf GUI: enum signals show their names, and a labelled code in a numeric signal (for example `invalid`) shows its label in the value column. The plot still draws that code's scaled value.
- Scripts: `MDF.get()` returns an enum as its names, and a labelled code in a numeric signal as NaN. An enum that also holds unlabelled values comes back numeric with NaN for the labelled ones; `raw=True` gives the codes.

## Tests
```bash
pip install -r requirements.txt pytest
python -m pytest
```

## License
See [LICENSE](LICENSE.txt) for details.
