#!/usr/bin/env python3
"""Fork-only, native Linux verification; never changes approved source refs."""
import collections
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time

ROOT = Path.cwd()
ENGINE = ROOT / "engine"
EVIDENCE = ROOT / "evidence"
EVIDENCE.mkdir(exist_ok=True)
ALLOWED = {
    "7f544dbf13c0972680fbb01db1dba8ebe3e7b60c": ("7.2.1", "c7f61a3fc7f7cb3b50b7df989255969999c15b7c"),
    "10b3580d94c15d2648fc16fcf100ac1b4c45351d": ("8.0.0-rc.5", "765474270376c0f72423045695dee40aea0dba97"),
}
RESULTS = []


def save(name, value):
    (EVIDENCE / name).write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def read_command(args, cwd=ENGINE):
    return subprocess.check_output(args, cwd=cwd, timeout=120, text=True)


def run(name, args, cwd=ENGINE, timeout=1200, env=None):
    """Every child has a private process group and checked, bounded finalization."""
    log = EVIDENCE / (name + ".log")
    started = time.monotonic()
    print(json.dumps({"start": name, "argv": args, "cwd": str(cwd)}), flush=True)
    timed_out = False
    cleanup_errors = []
    with log.open("w", encoding="utf-8") as output:
        process = subprocess.Popen(args, cwd=cwd, env=env, stdout=output,
                                   stderr=subprocess.STDOUT, start_new_session=True)
        try:
            code = process.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            timed_out = True
            try:
                os.killpg(process.pid, signal.SIGTERM)
            except ProcessLookupError:
                pass
            except OSError as error:
                cleanup_errors.append(str(error))
            try:
                code = process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                except OSError as error:
                    cleanup_errors.append(str(error))
                code = process.wait(timeout=10)
        finally:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                except OSError as error:
                    cleanup_errors.append(str(error))
                process.wait(timeout=10)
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
            run("affected-debug", affected + ["--", "--test-threads=1"])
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
