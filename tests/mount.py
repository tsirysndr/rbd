#!/usr/bin/env python3
# SPDX-License-Identifier: MIT
# Copyright (C) 2026 Tsiry Sandratraina
"""Run with the release provider and mount helper on PATH and a usable host FUSE."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
import os
import subprocess
import tempfile


@contextmanager
def mount(uri, *options):
    proc = subprocess.Popen(["rbd-mount", uri, *options], stdin=subprocess.PIPE,
                            stdout=subprocess.PIPE, text=True)
    try:
        line = proc.stdout.readline()
        assert line, "adapter did not mount"
        path = Path(line.rstrip("\n"))
        yield path
    finally:
        proc.stdin.close()
        assert proc.wait(timeout=40) == 0
    assert not path.exists()


with tempfile.TemporaryDirectory() as temporary:
    image = Path(temporary) / "export.raw"
    size = 8 << 20
    with image.open("xb") as disk:
        disk.truncate(size)
    server = subprocess.Popen(["rbd", str(image), "--listen", "127.0.0.1:0", "--write"],
                              stderr=subprocess.PIPE, text=True)
    try:
        uri = server.stderr.readline().split()[1]
        data = os.urandom((1 << 20) + 512)
        with mount(uri) as path, path.open("r+b", buffering=0) as disk:
            assert path.stat().st_size == size
            competing = subprocess.run(["rbd-mount", uri], input=b"", capture_output=True, timeout=15)
            assert competing.returncode and not competing.stdout
            disk.seek(size - len(data))
            assert disk.write(data) == len(data)
            os.fsync(disk.fileno())
            with ThreadPoolExecutor(max_workers=4) as readers:
                blocks = list(readers.map(lambda i: os.pread(disk.fileno(),4096,size-len(data)+i*4096),range(4)))
                assert b"".join(blocks) == data[:4*4096]
        with mount(uri, "--read-only") as path:
            with path.open("rb") as disk:
                disk.seek(-len(data), os.SEEK_END)
                assert disk.read() == data
            try:
                path.open("r+b").close()
            except OSError:
                pass
            else:
                raise AssertionError("read-only attachment accepted a writer")
        with image.open("rb") as backing:
            backing.seek(-len(data), os.SEEK_END)
            assert backing.read() == data
    finally:
        server.terminate()
        server.wait()
print("PASS: remote write, flush, read-only reattach, writer exclusion and mount cleanup")
