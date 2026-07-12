#!/usr/bin/env python3
"""
flrig_to_sdrconnect.py

One-way bridge: make SDRconnect follow FLRig's VFO.

    radio  ->  FLRig (owns the serial port)  ->  this script  ->  SDRconnect

FLRig already controls the rig and shares it over XML-RPC (default port 12345).
SDRconnect 1.0.6+ exposes a WebSocket control API (default port 5454). This script
polls FLRig for the active VFO frequency (and, optionally, mode) and pushes changes
into SDRconnect. Nothing here touches the serial port, Hamlib, or RigControl.

Prerequisites
-------------
  * FLRig running and controlling the radio.
  * SDRconnect 1.0.6 or newer, WebSocket server enabled in Preferences,
    a device selected, and the stream STARTED (control is ignored while stopped).
  * pip install websocket-client      (xmlrpc.client is in the stdlib)

Run
---
    python3 flrig_to_sdrconnect.py

Ctrl-C to stop.
"""

import json
import time
import xmlrpc.client

import websocket  # pip install websocket-client

# ---------------------------------------------------------------------------
# Config -- edit to taste
# ---------------------------------------------------------------------------
SDRCONNECT_WS = "ws://127.0.0.1:5454"
FLRIG_HOST    = "127.0.0.1"
FLRIG_PORT    = 12345

DEVICE        = "primary"   # "primary" or "secondary" (dual-tuner devices)
POLL_INTERVAL = 0.1         # seconds between FLRig polls (10 Hz)

FOLLOW_MODE   = True        # also mirror the demodulator mode
RECENTER_LO   = True        # move the SDR's LO when the freq leaves the visible span

# FLRig reports rig-specific mode strings; SDRconnect's demodulator enum is
# AM / USB / LSB / CW / SAM / NFM / WFM. Map best-effort; unmapped modes are skipped.
MODE_MAP = {
    "USB": "USB", "LSB": "LSB", "CW": "CW", "CWR": "CW", "CW-U": "CW", "CW-L": "CW",
    "AM": "AM", "SAM": "SAM", "FM": "NFM", "NFM": "NFM", "FM-N": "NFM", "WFM": "WFM",
    "USB-D": "USB", "LSB-D": "LSB", "DATA-U": "USB", "DATA-L": "LSB",
    "PKT-U": "USB", "PKT-L": "LSB", "DIGU": "USB", "DIGL": "LSB", "RTTY": "USB",
}


# ---------------------------------------------------------------------------
# SDRconnect WebSocket helpers
# ---------------------------------------------------------------------------
def set_prop(ws, prop, value, device=DEVICE):
    ws.send(json.dumps({
        "event_type": "set_property",
        "property": prop,
        "device": device,
        "value": str(value),
    }))


def get_prop(ws, prop, device=DEVICE, timeout=2.0):
    """Send a get_property and wait for the matching response, ignoring pushes."""
    ws.send(json.dumps({
        "event_type": "get_property",
        "property": prop,
        "device": device,
        "value": "",
    }))
    ws.settimeout(timeout)
    deadline = time.time() + timeout
    while time.time() < deadline:
        msg = ws.recv()
        if isinstance(msg, (bytes, bytearray)):   # binary IQ/audio/spectrum frame
            continue
        data = json.loads(msg)
        if (data.get("event_type") == "get_property_response"
                and data.get("property") == prop):
            return data.get("value")
    return None


def drain(ws):
    """Discard any pushed frames so the socket buffer doesn't grow."""
    ws.settimeout(0.01)
    try:
        while True:
            ws.recv()
    except Exception:
        pass


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    flrig = xmlrpc.client.ServerProxy(f"http://{FLRIG_HOST}:{FLRIG_PORT}")

    print(f"Connecting to SDRconnect at {SDRCONNECT_WS} ...")
    ws = websocket.create_connection(SDRCONNECT_WS, timeout=2)
    print("Connected. Following FLRig -- Ctrl-C to stop.")

    span = None
    if RECENTER_LO:
        try:
            sr = get_prop(ws, "device_sample_rate")
            span = float(sr) if sr is not None else None
        except Exception:
            span = None

    center = None
    last_freq = None
    last_mode = None

    while True:
        # --- read FLRig ---
        try:
            freq = int(float(flrig.rig.get_vfo()))   # active VFO freq, Hz (string)
        except Exception as e:
            print(f"FLRig read failed ({e}); retrying...")
            time.sleep(1)
            continue

        # --- frequency ---
        if freq != last_freq:
            if RECENTER_LO and span:
                # Keep the tuned freq inside ~80% of the visible span and off the
                # DC spike: place it at +25% of span from the LO.
                if center is None or abs(freq - center) > span * 0.4:
                    center = freq - int(span * 0.25)
                    set_prop(ws, "device_center_frequency", center)
            set_prop(ws, "device_vfo_frequency", freq)
            last_freq = freq
            print(f"VFO -> {freq/1e6:.6f} MHz")

        # --- mode (optional) ---
        if FOLLOW_MODE:
            try:
                m = flrig.rig.get_mode()
            except Exception:
                m = None
            if m and m != last_mode:
                target = MODE_MAP.get(m.strip().upper())
                if target:
                    set_prop(ws, "demodulator", target)
                    print(f"Mode {m} -> {target}")
                else:
                    print(f"Mode {m}: no SDRconnect equivalent, leaving as-is")
                last_mode = m

        drain(ws)
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nStopped.")
