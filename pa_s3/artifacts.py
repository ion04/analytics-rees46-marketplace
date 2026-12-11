"""Publish complete artifact runs and point readers to the latest successful one."""

import json
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4


def write_json(path, data):
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
                    encoding="utf-8")


@contextmanager
def publish(root):
    root.mkdir(parents=True, exist_ok=True)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:8]
    with TemporaryDirectory(prefix=".staging-", dir=root) as temp:
        staging = Path(temp)
        run = staging / run_id
        run.mkdir()
        yield run
        run.rename(root / run_id)
        pointer = staging / "latest.json"
        write_json(pointer, {"run_id": run_id})
        pointer.replace(root / "latest.json")


def latest(root):
    pointer = json.loads((root / "latest.json").read_text(encoding="utf-8"))
    return root / pointer["run_id"]
