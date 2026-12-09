import contextlib
import shutil
import socket
import subprocess
from time import monotonic, sleep

import pytest

from kola import KolaIOError, Q


@pytest.fixture(scope="session")
def q():
    executable = shutil.which("q")
    if executable is None:
        pytest.skip("q binary not found on PATH — install kdb+/q to run these tests")

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]

    with subprocess.Popen(
        [executable, "-p", str(port)],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
    ) as process:
        conn = Q("127.0.0.1", port, timeout=1)
        try:
            deadline = monotonic() + 10
            while monotonic() < deadline:
                if process.poll() is not None:
                    pytest.fail(
                        f"q exited during startup with code {process.returncode}"
                    )
                try:
                    pid = conn.sync(".z.i")
                except KolaIOError:
                    sleep(0.1)
                    continue
                if pid != process.pid:
                    pytest.fail(f"Port {port} belongs to another process")
                break
            else:
                pytest.fail(f"q did not start on port {port} within 10 seconds")
            yield conn
        finally:
            with contextlib.suppress(KolaIOError):
                conn.disconnect()
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()
