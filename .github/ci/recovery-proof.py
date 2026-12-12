"""Finite public DataLoader contract proof using the already-qualified Linux supervisor."""
import contextlib
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys

root = Path.cwd()
evidence = root / "evidence"
evidence.mkdir()
spec = importlib.util.spec_from_file_location("owned", root / "control/.github/ci/owned-process.py")
owned = importlib.util.module_from_spec(spec)
spec.loader.exec_module(owned)
owned.ROOT = root / "engine"
custody = []
cleanup = owned.cleanup_command


def tracked_cleanup(child, start):
    errors = cleanup(child, start)
    custody.append({"pid": child.pid, "start": start, "returncode": child.returncode, "cleanup_errors": errors})
    (evidence / "process-custody.json").write_text(json.dumps(custody, indent=2))
    return errors


owned.cleanup_command = tracked_cleanup
env = dict(os.environ)
source = owned.checked(["git", "rev-parse", "HEAD"], env).strip()
assert source == env["EXPECTED_SOURCE"]
files = ["tests/dataloader_spawn_recovery.rs", "Cargo.lock", "src/dataloader/mod.rs"]
identity = {name: hashlib.sha256((root / "engine" / name).read_bytes()).hexdigest() for name in files}
(evidence / "test.rs").write_bytes((root / "engine/tests/dataloader_spawn_recovery.rs").read_bytes())
(evidence / "Cargo.lock").write_bytes((root / "engine/Cargo.lock").read_bytes())
features = "dataloader" if env["ENGINE_LINE"] == "7" else "dataloader,tokio"
command = ["cargo", "test", "--locked", "--no-default-features", "--features", features, "--test", "dataloader_spawn_recovery", "--", "--test-threads=1"]
(evidence / "identity.json").write_text(json.dumps({"source": source, "sha256": identity, "command": command}, indent=2))
try:
    with (evidence / "test.log").open("w") as output, contextlib.redirect_stdout(output):
        owned.checked(command, env, timeout=900)
finally:
    log = evidence / "test.log"
    print(log.read_text(errors="replace"), flush=True)
    (evidence / "log-digest.json").write_text(json.dumps({"sha256": hashlib.sha256(log.read_bytes()).hexdigest(), "custody_errors": [x for x in custody if x["cleanup_errors"]]}, indent=2))
