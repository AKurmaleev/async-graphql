#!/usr/bin/env python3
"""Fork-only, native Linux verification; never changes approved source refs."""
import collections
import contextlib
import importlib.util
import io
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

assert sys.version_info >= (3, 11), "The reviewed supervisor requires Python 3.11+"
ROOT = Path.cwd()
ENGINE = ROOT / "engine"
EVIDENCE = ROOT / "evidence"
EVIDENCE.mkdir(exist_ok=True)
ALLOWED = {
    "092793e3e3cb3d77054d1ade339e1598c8e31358": ("7.2.1", "9966635bf0ec1c553cf82a6916ec8afe171dfcd1"),
    "50aedfd8fc7c64f4968dad79b08c10bb7e169c83": ("8.0.0-rc.5", "eb48c5231ef7e7cf74d9a6cf38f0c78ad9dab365"),
}
RESULTS = []
PROCESS_CUSTODY = []
_spec = importlib.util.spec_from_file_location("owned_process", Path(__file__).with_name("owned-process.py"))
SUPERVISOR = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(SUPERVISOR)
_original_cleanup = SUPERVISOR.cleanup_command


def record_cleanup(child, start):
    errors = _original_cleanup(child, start)
    PROCESS_CUSTODY.append({"pid": child.pid, "start": start, "cleanup_errors": errors,
                            "returncode": child.returncode})
    (EVIDENCE / "process-custody.json").write_text(json.dumps(PROCESS_CUSTODY, indent=2) + "\n")
    return errors


SUPERVISOR.cleanup_command = record_cleanup


def save(name, value):
    (EVIDENCE / name).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_command(args, cwd=ENGINE):
    SUPERVISOR.ROOT = cwd
    with contextlib.redirect_stdout(io.StringIO()):
        return SUPERVISOR.checked(args, dict(os.environ), timeout=120)


def run(name, args, cwd=ENGINE, timeout=1200, env=None):
    """Reuse the package's independently qualified, identity-anchored Linux supervisor."""
    log = EVIDENCE / (name + ".log")
    started = time.monotonic()
    print(json.dumps({"start": name, "argv": args, "cwd": str(cwd)}), flush=True)
    timed_out = False
    cleanup_errors = []
    code = 0
    SUPERVISOR.ROOT = cwd
    with log.open("w", encoding="utf-8") as output, contextlib.redirect_stdout(output):
        try:
            SUPERVISOR.checked(args, env if env is not None else dict(os.environ), timeout=timeout)
        except InterruptedError:
            raise  # Cancellation must not start the next verification command.
        except Exception as error:
            code = 1
            timed_out = isinstance(error, subprocess.TimeoutExpired)
            cleanup_errors = list(getattr(error, "__notes__", []))
            print(str(error), flush=True)
        finally:
            if PROCESS_CUSTODY:
                cleanup_errors.extend(PROCESS_CUSTODY[-1]["cleanup_errors"])
                if code == 0 and PROCESS_CUSTODY[-1]["returncode"] != 0:
                    code = PROCESS_CUSTODY[-1]["returncode"] or 1
    text = log.read_text(encoding="utf-8", errors="replace")
    summaries = [line for line in text.splitlines() if line.startswith("test result:")]
    result = {"name": name, "argv": args, "cwd": str(cwd), "exit": code,
              "timeout": timed_out, "cleanup_errors": cleanup_errors,
              "seconds": round(time.monotonic() - started, 3),
              "log_sha256": digest(log), "test_summaries": summaries}
    RESULTS.append(result)
    save("results.json", RESULTS)
    print(json.dumps(result), flush=True)
    if code or timed_out or cleanup_errors:
        print("\n".join(text.splitlines()[-45:]), flush=True)
    return code == 0 and not timed_out and not cleanup_errors


def metadata(cwd=ENGINE):
    data = json.loads(read_command(["cargo", "metadata", "--locked", "--format-version=1", "--no-deps"], cwd))
    return next(package for package in data["packages"] if package["name"] == "async-graphql")


def install_locks():
    source = ROOT / "resolution" / "engine"
    prior = json.loads((ROOT / "resolution/evidence/provenance.json").read_text())
    assert prior["tested_source_sha"] == os.environ["EXPECTED_SOURCE"]
    for relative in ("Cargo.lock", "examples/Cargo.lock"):
        lock = source / relative
        assert digest(lock) == prior["locks_sha256"][relative]
        shutil.copyfile(lock, ENGINE / relative)


def provenance():
    source = os.environ["EXPECTED_SOURCE"]
    assert source in ALLOWED, "Only the two reviewed immutable source SHAs are admitted"
    assert read_command(["git", "rev-parse", "HEAD"]).strip() == source
    assert read_command(["git", "status", "--porcelain", "--untracked-files=no"]).strip() == ""
    value = {"tested_source_sha": source, "version": ALLOWED[source][0],
             "workflow_sha": os.environ["WORKFLOW_SHA"],
             "workflow_ref": os.environ["WORKFLOW_REF"],
             "supervisor_sha256": digest(Path(__file__).with_name("owned-process.py")),
                          "python": sys.version,
             "source_tree": read_command(["git", "rev-parse", "HEAD^{tree}"]).strip(),
             "examples_gitlink": read_command(["git", "ls-tree", "HEAD", "examples"]).strip(),
             "rustc": read_command(["rustc", "-Vv"]), "cargo": read_command(["cargo", "-V"]),
             "locks_sha256": {relative: digest(ENGINE / relative)
                              for relative in ("Cargo.lock", "examples/Cargo.lock")
                              if (ENGINE / relative).exists()}}
    save("provenance.json", value)
    print(json.dumps(value), flush=True)
    return value


def strict_diagnostics(name):
    values = []
    for line in (EVIDENCE / (name + ".log")).read_text(errors="replace").splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            continue
        if item.get("reason") != "compiler-message":
            continue
        message = item["message"]
        if message.get("level") != "error":
            continue
        code = (message.get("code") or {}).get("code")
        spans = [{"file": span["file_name"], "text": [row["text"] for row in span.get("text", [])]}
                 for span in message.get("spans", []) if span.get("is_primary")]
        values.append({"code": code, "message": message["message"], "primary_source": spans})
    return values


def main():
    mode = sys.argv[1]
    if mode not in ("resolve", "verify", "format", "strict"):
        raise ValueError("Unknown mode")
    if mode in ("verify", "strict"):
        install_locks()
    proof = provenance()
    if mode == "resolve":
        root_ok = run("resolve-root", ["cargo", "generate-lockfile"], timeout=600)
        example_ok = run("resolve-examples", ["cargo", "generate-lockfile"], ENGINE / "examples", 600)
        if not (root_ok and example_ok):
            return 1
        provenance()
        return 0
    if mode == "format":
        run("format-root", ["cargo", "+nightly-2025-04-09", "fmt", "--all", "--", "--check"])
        run("format-examples", ["cargo", "+nightly-2025-04-09", "fmt", "--all", "--", "--check"], ENGINE / "examples")
    else:
        package = metadata()
        assert package["version"] == proof["version"]
        assert package["rust_version"] == "1.89.0"
        features = ",".join(sorted(key for key in package["features"] if key != "boxed-trait"))
        core = "dynamic-schema,dataloader,log"
        if package["version"].startswith("8."):
            core += ",tokio"
        save("features.json", {"upstream_test_features_except_boxed_trait": features, "affected_features": core})
        if mode == "strict":
            baseline = ROOT / "baseline"
            assert os.environ["EXPECTED_BASELINE"] == ALLOWED[os.environ["EXPECTED_SOURCE"]][1]
            assert read_command(["git", "rev-parse", "HEAD"], baseline).strip() == os.environ["EXPECTED_BASELINE"]
            shutil.copyfile(ENGINE / "Cargo.lock", baseline / "Cargo.lock")
            assert digest(baseline / "Cargo.lock") == digest(ENGINE / "Cargo.lock")
            lint_flags = ["--", "-D", "unused_must_use", "-D", "clippy::let_underscore_must_use", "-D", "clippy::unused_result_ok"]
            for label, cwd in (("head", ENGINE), ("baseline", baseline)):
                environment = dict(os.environ, CARGO_TARGET_DIR=str(ROOT / (label + "-target")))
                run("strict-core-" + label,
                    ["cargo", "clippy", "--locked", "-p", "async-graphql", "--no-default-features",
                     "--features", core, "--lib", "--message-format=json"] + lint_flags, cwd, env=environment)
                run("strict-workspace-" + label,
                    ["cargo", "clippy", "--locked", "--workspace", "--all-targets", "--features", features,
                     "--message-format=json"] + lint_flags, cwd, env=environment)
            comparison = {"baseline_sha": os.environ["EXPECTED_BASELINE"],
                          "note": "Both feature and independently committed prerequisite-only baselines must pass unchanged strict flags; original upstream red diagnostics remain retained separately."}
            for scope in ("core", "workspace"):
                head = strict_diagnostics("strict-" + scope + "-head")
                base = strict_diagnostics("strict-" + scope + "-baseline")
                encode = lambda values: collections.Counter(json.dumps(item, sort_keys=True) for item in values)
                comparison[scope] = {"head_errors": len(head), "baseline_errors": len(base),
                                     "equal_error_multisets": encode(head) == encode(base),
                                     "head_only": list((encode(head) - encode(base)).elements()),
                                     "baseline_only": list((encode(base) - encode(head)).elements())}
                save("strict-" + scope + "-diagnostics.json", {"head": head, "baseline": base})
            save("strict-comparison.json", comparison)
            print(json.dumps(comparison), flush=True)
        else:
            tests = ["dynamic_subscription_errors", "dynamic_subscription_completion", "dynamic_subscription_controls",
                     "dynamic_field_error", "dynamic_error_propagation", "dynamic_completion",
                     "dynamic_scalar_validation", "validation_cache", "request_parsed_query", "extension", "subscription"]
            affected = ["cargo", "test", "--locked", "-p", "async-graphql", "--no-default-features", "--features", core, "--lib"]
            for target in tests:
                affected += ["--test", target]
            run("websocket-forwarding-contracts", ["cargo", "test", "--locked", "-p", "async-graphql-warp", "--test", "connection", "--", "--test-threads=1"])
            run("affected-debug", affected + ["--", "--test-threads=1"])
            run("spawn-recovery-contracts", ["cargo", "test", "--locked", "-p", "async-graphql", "--no-default-features", "--features", core, "--test", "dataloader_spawn_recovery", "--", "--test-threads=1"])
            run("cancellation-contracts", ["cargo", "test", "--locked", "-p", "async-graphql", "--no-default-features", "--features", core, "--test", "dataloader_cancellation", "--", "--test-threads=1"])
            if package["version"].startswith("8."):
                run("spawner-and-cache-contracts", ["cargo", "test", "--locked", "--no-default-features", "--features", "dynamic-schema,dataloader,tokio,log,apollo_persisted_queries", "--test", "closure_prerequisites", "--", "--test-threads=1"])
            run("parser-codegen-freshness", ["cargo", "test", "--locked", "-p", "async-graphql-parser", "--test", "codegen"])
            run("parser-contracts", ["cargo", "test", "--locked", "-p", "async-graphql-parser", "--lib", "--test", "recursion_limit", "--", "--test-threads=1"])
            run("affected-doctests", ["cargo", "test", "--locked", "-p", "async-graphql", "--no-default-features", "--features", core, "--doc"])
            if os.environ["TEST_TOOLCHAIN"] == "stable":
                run("affected-release", affected[:2] + ["--release"] + affected[2:] + ["--", "--test-threads=1"])
            run("wasm-no-defaults", ["cargo", "check", "--locked", "--no-default-features", "--target", "wasm32-unknown-unknown"])
            run("upstream-build-all-features", ["cargo", "build", "--locked", "--all-features"])
            run("upstream-build-except-boxed", ["cargo", "build", "--locked", "--features", features])
            run("upstream-workspace-build", ["cargo", "build", "--locked", "--workspace"])
            run("workspace-all-targets-check", ["cargo", "check", "--locked", "--workspace", "--all-targets", "--features", features])
            run("upstream-workspace-tests", ["cargo", "test", "--locked", "--workspace", "--features", features, "--no-fail-fast", "--", "--test-threads=1"])
            run("upstream-clippy", ["cargo", "clippy", "--locked", "--all"])
            run("upstream-examples-clippy", ["cargo", "clippy", "--locked", "--all"], ENGINE / "examples")
            run("upstream-examples-build", ["cargo", "build", "--locked", "--workspace"], ENGINE / "examples")
    run("source-unchanged", ["git", "diff", "--exit-code"])
    if mode in ("verify", "strict"):
        assert proof["locks_sha256"]["Cargo.lock"] == digest(ENGINE / "Cargo.lock"), "Locked graph changed"
    return int(any(result["exit"] != 0 or result["timeout"] or result["cleanup_errors"] for result in RESULTS))


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as error:
        save("orchestration-error.json", {"type": type(error).__name__, "message": str(error)})
        raise
