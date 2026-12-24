import os
import selectors
import subprocess
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

TOKEN = "python-sdk-test"


@contextmanager
def server(binary: str, directory: str | None = None) -> Iterator[str]:
    """Run an isolated server on a port assigned by the OS."""
    with tempfile.TemporaryDirectory() as tmp:
        child = subprocess.Popen(
            [str(Path(binary).resolve()), "serve", "--addr", "127.0.0.1:0", "--workers", "2"],
            cwd=directory or tmp,
            env={**os.environ, "SYSTOLE_TOKEN": TOKEN},
            stderr=subprocess.PIPE,
        )
        try:
            assert child.stderr
            with selectors.DefaultSelector() as selector:
                selector.register(child.stderr, selectors.EVENT_READ)
                if not selector.select(20):
                    raise TimeoutError("Server did not start")
            line = child.stderr.readline().decode().strip()
            if not line.startswith("Listening on http://127.0.0.1:"):
                raise RuntimeError(line)
            yield line.removeprefix("Listening on ")
        finally:
            child.terminate()
            try:
                child.wait(timeout=10)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()
                raise
            finally:
                if child.stderr:
                    child.stderr.close()
            if child.returncode:
                raise RuntimeError(f"Server exited with {child.returncode}")
