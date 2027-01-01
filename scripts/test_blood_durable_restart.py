#!/usr/bin/env python3
"""Exercise a native Blood-owned socket across real process SIGKILL.

The caller builds the Blood worker and existing mqtt-broker binary first; this
script creates no remote connections and installs nothing. Linux only.
"""

import argparse
import os
import re
import selectors
import socket
import subprocess
import threading
import time
from pathlib import Path


def start_broker(executable):
    process = subprocess.Popen(
        [str(executable), "--bind", "127.0.0.1", "--port", "0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"broker exited: {process.returncode}")
        if selector.select(timeout=0.1):
            line = process.stdout.readline()
            match = re.search(r"port=(\d+).*mqtt-broker listening|mqtt-broker listening.*port=(\d+)", line)
            if match:
                selector.close()
                return process, int(match.group(1) or match.group(2))
    process.kill()
    process.wait()
    raise RuntimeError("broker did not report its listening port")


def run_worker(executable, env, mode, marker, kill=False):
    env = {**env, "STEM_DURABLE_MODE": mode, "STEM_DURABLE_MARKER": str(marker)}
    process = subprocess.Popen([str(executable)], env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        if kill:
            deadline = time.monotonic() + 30
            while not marker.exists():
                if process.poll() is not None:
                    out, err = process.communicate()
                    raise RuntimeError(f"Blood {mode} exited {process.returncode}: {out}\n{err}")
                if time.monotonic() >= deadline:
                    raise RuntimeError(f"Blood {mode} did not reach its crash cut")
                time.sleep(0.01)
            process.kill()  # SIGKILL: neither Blood nor Rust gets destructors.
            out, err = process.communicate(timeout=10)
            if process.returncode != -9:
                raise RuntimeError(f"Blood {mode}: expected SIGKILL, got {process.returncode}: {out}\n{err}")
        else:
            out, err = process.communicate(timeout=30)
            if process.returncode != 0:
                raise RuntimeError(f"Blood {mode} exited {process.returncode}: {out}\n{err}")
    finally:
        if process.poll() is None:
            process.kill()
            process.wait()


def read_mqtt_frame(stream):
    def exact(size):
        data = bytearray()
        while len(data) < size:
            part = stream.recv(size - len(data))
            if not part:
                raise RuntimeError("unexpected EOF from Blood worker")
            data.extend(part)
        return bytes(data)
    header = exact(1)
    multiplier = 1
    remaining = 0
    for _ in range(4):
        byte = exact(1)[0]
        header += bytes([byte])
        remaining += (byte & 127) * multiplier
        if not byte & 128:
            if remaining > 262144:
                raise RuntimeError("oversized MQTT test frame")
            return header + exact(remaining)
        multiplier *= 128
    raise RuntimeError("malformed MQTT test frame")


def negative_pubrec_restart(worker, scratch, libdir):
    """The peer emits a final negative PUBREC, consumed but not committed."""
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    listener.settimeout(30)
    failures = []

    def peer():
        try:
            with listener:
                stream, _ = listener.accept()
                with stream:
                    stream.settimeout(10)
                    if read_mqtt_frame(stream)[0] != 0x10:
                        raise RuntimeError("expected CONNECT")
                    stream.sendall(bytes([0x20, 3, 0, 0, 0]))
                    if read_mqtt_frame(stream)[0] >> 4 != 3:
                        raise RuntimeError("expected PUBLISH")
                    stream.sendall(bytes([0x50, 4, 0, 1, 0x87, 0]))
        except Exception as error:  # surfaced on the parent thread below
            failures.append(error)

    thread = threading.Thread(target=peer, daemon=True)
    thread.start()
    marker = scratch / "v5-negative.ready"
    env = {
        **os.environ,
        "LD_LIBRARY_PATH": f"{libdir}:{os.environ.get('LD_LIBRARY_PATH', '')}",
        "STEM_DURABLE_PORT": str(listener.getsockname()[1]),
        "STEM_DURABLE_V5": "1",
        "STEM_DURABLE_CLIENT": "blood-restart-v5-negative",
        "STEM_DURABLE_JOURNAL": str(scratch / "v5-negative.journal"),
    }
    try:
        run_worker(worker, env, "pending-read", marker, kill=True)
    finally:
        thread.join(timeout=30)
    if thread.is_alive():
        raise RuntimeError("negative PUBREC peer did not stop")
    if failures:
        raise RuntimeError(f"negative PUBREC peer failed: {failures[0]}")
    run_worker(worker, env, "verify-uncertain", marker)
    print("Blood SIGKILL restart passed: v5-negative-pubrec (scripted peer)", flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("worker", type=Path)
    parser.add_argument("broker", type=Path)
    parser.add_argument("scratch", type=Path)
    parser.add_argument("libdir", type=Path)
    args = parser.parse_args()
    broker, port = start_broker(args.broker)
    try:
        for v5 in (False, True):
            for cut in ("first", "pending-read"):
                label = f"{'v5' if v5 else 'v311'}-{cut}"
                marker = args.scratch / f"{label}.ready"
                env = {
                    **os.environ,
                    "LD_LIBRARY_PATH": f"{args.libdir}:{os.environ.get('LD_LIBRARY_PATH', '')}",
                    "STEM_DURABLE_PORT": str(port),
                    "STEM_DURABLE_V5": "1" if v5 else "0",
                    "STEM_DURABLE_CLIENT": f"blood-restart-{label}",
                    "STEM_DURABLE_JOURNAL": str(args.scratch / f"{label}.journal"),
                }
                run_worker(args.worker, env, cut, marker, kill=True)
                # Process is joined, and it alone owned the client descriptor.
                time.sleep(0.1)
                if cut == "pending-read":
                    run_worker(args.worker, env, "verify-uncertain", marker)
                elif v5:
                    # An MQTT 5 PUBLISH that was written while its PUBREC was
                    # never read may have been rejected, so recovery fences the
                    # exchange instead of retransmitting it.
                    run_worker(args.worker, env, "verify-unknown", marker)
                else:
                    run_worker(args.worker, env, "resume", marker)
                    run_worker(args.worker, env, "verify", marker)
                    run_worker(args.worker, env, "verify-acked", marker)
                print(f"Blood SIGKILL restart passed: {label}", flush=True)
        negative_pubrec_restart(args.worker, args.scratch, args.libdir)
    finally:
        broker.terminate()
        try:
            broker.wait(timeout=10)
        except subprocess.TimeoutExpired:
            broker.kill()
            broker.wait()


if __name__ == "__main__":
    main()
