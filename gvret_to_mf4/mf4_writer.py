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

import logging
import numpy as np
from asammdf import MDF, Signal
from concurrent.futures import ThreadPoolExecutor


class CAN_MF4_Writer:
    """Accumulates decoded CAN signals and writes them to an MF4 file.

    Usage:
        writer = CAN_MF4_Writer()
        for each CAN message:
            decoded = db.decode_message(msg_id, msg_data, decode_choices=False)
            writer.add_decoded_message(decoded, timestamp, msg_id)
        writer.save("output.mf4")
    """

    def __init__(self):
        self._data = {}        # signal_name -> (timestamps[], values[])
        self._message_count = 0
        self._unique_ids = set()

    def add_decoded_message(self, decoded: dict, timestamp: float, msg_id: int = 0):
        """Add all signals from a decoded CAN message.

        Args:
            decoded: Dict of {signal_name: value} from cantools.decode_message()
            timestamp: Message timestamp in seconds
            msg_id: CAN arbitration ID (for tracking unique message counts)
        """
        self._message_count += 1
        self._unique_ids.add(msg_id)
        for signal_name, value in decoded.items():
            if signal_name not in self._data:
                self._data[signal_name] = ([], [])
            self._data[signal_name][0].append(timestamp)
            self._data[signal_name][1].append(value)

    def save(self, output_file: str):
        """Sort signals by timestamp, deduplicate, and save to MF4.

        Ensures each signal has strictly increasing timestamps as required by MF4.
        Uses thread pool for parallel signal processing.
        """
        logging.info(f"Saving {self._message_count} messages to {output_file}")
        mdf = MDF()

        with ThreadPoolExecutor() as executor:
            for sig in executor.map(_sort_and_create_signal, self._data.items()):
                if sig is not None:
                    mdf.append(sig)

        mdf.save(output_file)
        logging.info(f"Saved to {output_file}")

    @property
    def message_count(self):
        return self._message_count

    @property
    def unique_id_count(self):
        return len(self._unique_ids)

    @property
    def signal_names(self):
        return list(self._data.keys())

    @property
    def data(self):
        """Raw signal data dict: {name: (timestamps[], values[])}. Read-only access."""
        return self._data


def _sort_and_create_signal(args):
    """Sort a signal's samples by timestamp and remove duplicates.

    Returns an asammdf Signal with strictly increasing timestamps, or None if empty.
    """
    key, value = args
    timestamps, samples = value[0], value[1]
    timestamps = np.array(timestamps)
    samples = np.array(samples)
    if len(timestamps) == 0:
        return None
    order = np.argsort(timestamps)
    sorted_timestamps = timestamps[order]
    sorted_samples = samples[order]
    # Vectorized strictly increasing filter
    mask = np.concatenate(([True], sorted_timestamps[1:] > sorted_timestamps[:-1]))
    if not np.any(mask):
        return None
    sig = Signal(
        samples=sorted_samples[mask],
        timestamps=sorted_timestamps[mask],
        name=key,
        encoding='utf-8',
        unit=''
    )
    return sig
