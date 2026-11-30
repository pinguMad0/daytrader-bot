import subprocess
import sys
import time
from pathlib import Path

import pytest

from daytrader.locking import SingleWriterLock


def test_second_writer_is_rejected_until_first_releases(tmp_path: Path) -> None:
    path = tmp_path / "writer.lock"

    with SingleWriterLock(path), pytest.raises(RuntimeError, match="already in use"), SingleWriterLock(path):
        pass

    with SingleWriterLock(path):
        pass
    assert path.read_text(encoding="ascii").strip().isdigit()


def test_independent_process_is_excluded_and_crash_releases_lock(tmp_path: Path) -> None:
    path = tmp_path / "writer.lock"
    script = (
        "import time\n"
        "from pathlib import Path\n"
        "from daytrader.locking import SingleWriterLock\n"
        f"with SingleWriterLock(Path({str(path)!r})):\n"
        "    print('locked', flush=True)\n"
        "    time.sleep(30)\n"
    )
    process = subprocess.Popen(
        [sys.executable, "-c", script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout is not None
        assert process.stdout.readline().strip() == "locked"
        with pytest.raises(RuntimeError, match="already in use"), SingleWriterLock(path):
            pass
    finally:
        process.terminate()
        process.wait(timeout=5)

    deadline = time.monotonic() + 5
    while True:
        try:
            with SingleWriterLock(path):
                pass
            break
        except RuntimeError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.05)
