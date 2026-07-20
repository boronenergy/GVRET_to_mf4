# Copyright 2025 Boron Energy Corp.

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#     http://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import logging
from .core import convert_gvret_to_mf4

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    parser = argparse.ArgumentParser(description="Convert GVRET log files to MF4 format using a DBC file.")
    parser.add_argument("input_file", help="Path to the GVRET CSV log file")
    parser.add_argument("output_file", help="Path to save the MF4 file")
    parser.add_argument("dbc_path", help="Path to the DBC file for CAN decoding")
    parser.add_argument("--time_unit", default="us", choices=["s", "ms", "us"], help="Unit of the time column: s, ms, us (default: us)")
    args = parser.parse_args()
    try:
        convert_gvret_to_mf4(
            input_file=args.input_file,
            output_file=args.output_file,
            dbc_path=args.dbc_path,
            time_unit=args.time_unit
        )
    except Exception as e:
        logging.error(f"Conversion failed: {e}")
        input("\nAn error occurred. Press Enter to exit...")
        raise SystemExit(1)
