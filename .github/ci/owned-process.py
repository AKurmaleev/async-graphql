"""Finite Linux-native Reverb/Pusher qualification; no Docker or shared services."""
from contextlib import contextmanager
import json
import os
from pathlib import Path
import queue
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time

ROOT = Path(__file__).resolve().parents[2]


def require_linux():
    if sys.platform != 'linux' or not hasattr(os, 'WNOWAIT') or not Path('/proc/self/stat').is_file():
        raise RuntimeError('Reverb supervisor requires Linux waitid/WNOWAIT and procfs; Windows is unsupported')
    if threading.current_thread() is not threading.main_thread():
        raise RuntimeError('Reverb supervisor requires the main thread for cancellation handling')


@contextmanager
def interruptions():
    require_linux()  # Before directories or processes, including direct checked() callers.
    previous = signal.getsignal(signal.SIGTERM)
    def interrupted(signum, frame):
        raise InterruptedError('Supervisor received SIGTERM')
    signal.signal(signal.SIGTERM, interrupted)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


@contextmanager
def cleanup_signals():
    previous = {sig: signal.signal(sig, signal.SIG_IGN)
                for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


@contextmanager
def launch_signals():
    # Defer Python cancellation until Popen has returned into the owner's try/finally.
    # Caught (not ignored/blocked) dispositions reset on exec, preserving child signals.
    pending = []
    def deferred(signum, frame):
        if not pending:
            pending.append(signum)
    previous = {sig: signal.signal(sig, deferred) for sig in (signal.SIGINT, signal.SIGTERM)}
    try:
        yield pending
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def raise_pending(pending):
    if pending:
        if pending[0] == signal.SIGINT:
            raise KeyboardInterrupt
        raise InterruptedError('Supervisor received SIGTERM during launch')


def process_stat(pid):
    fields = Path('/proc', str(pid), 'stat').read_text().rsplit(')', 1)[1].split()
    return fields[0], int(fields[2]), int(fields[3]), fields[19]


def live_group_members(group):
    members = []
    for path in Path('/proc').glob('[0-9]*/stat'):
        try:
            state, pgid, session, start = process_stat(int(path.parent.name))
        except FileNotFoundError:
            continue  # Process exited during this procfs observation.
        if pgid == group and session == group and state != 'Z':
            members.append((int(path.parent.name), start))
    return members


def cleanup_command(child, start):
    """Keep the unreaped session leader as the group identity anchor until final signalling."""
    errors = []
    with cleanup_signals():
        # Always deliver the final KILL, even after a graceful exit: a root exit/pipe EOF
        # alone cannot prove that a descendant has stopped or finished forking.
        for sig, grace in ((signal.SIGTERM, .5), (signal.SIGKILL, 2)):
            try:
                _, pgid, session, observed_start = process_stat(child.pid)
                if (pgid, session) != (child.pid, child.pid) or (start is not None and observed_start != start):
                    raise RuntimeError('Owned process-group anchor changed; refusing signal')
                os.killpg(child.pid, sig)
            except (OSError, RuntimeError) as error:
                errors.append(f'group signal {sig}: {error}')
            try:
                deadline = time.monotonic() + grace
                while live_group_members(child.pid) and time.monotonic() < deadline:
                    time.sleep(.02)
            except OSError as error:
                errors.append(f'group observation: {error}')
        try:
            remaining = live_group_members(child.pid)
            if remaining:
                errors.append(f'Owned process group still live after KILL: {remaining}')
        except OSError as error:
            errors.append(f'final group observation: {error}')
        # No group signals are allowed after this wait releases the leader's identity.
        try:
            child.wait(timeout=2)
        except (OSError, subprocess.TimeoutExpired) as error:
            errors.append(f'command wait: {error}')
    return errors


def checked(args, env, timeout=600):
    with interruptions(), tempfile.TemporaryFile() as output:
        child = None
        start = None
        primary = None
        max_bytes = 16 * 1024 * 1024
        try:
            with launch_signals() as launch_pending:
                child = subprocess.Popen(args, cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                                         stdout=output, stderr=subprocess.STDOUT,
                                         start_new_session=True, shell=False)
            raise_pending(launch_pending)
            # Popen completed setsid before exec. Never poll()/wait()/communicate()
            # before cleanup: WNOWAIT observes exit without releasing PID/PGID ownership.
            start = process_stat(child.pid)[3]
            deadline = time.monotonic() + timeout
            while True:
                if os.fstat(output.fileno()).st_size > max_bytes:
                    raise RuntimeError('Command output exceeded 16 MiB capture budget')
                status = os.waitid(os.P_PID, child.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
                if status is not None:
                    if live_group_members(child.pid):
                        raise RuntimeError('Command exited with live process-group descendants')
                    break
                if time.monotonic() >= deadline:
                    raise subprocess.TimeoutExpired(args, timeout)
                time.sleep(.02)
        except BaseException as error:
            primary = error
        finally:
            if child is not None:
                errors = cleanup_command(child, start)
                if errors:
                    if primary is None:
                        primary = RuntimeError('; '.join(errors))
                    else:
                        primary.add_note('Command cleanup errors: ' + '; '.join(errors))
        # A regular file cannot be held open as an EOF wait by an orphaned pipe writer.
        output.seek(0)
        text = output.read(max_bytes).decode('utf-8', errors='replace')
        try:
            print(text, flush=True)
        except OSError as error:
            if primary is None:
                raise
            primary.add_note(f'Captured output reporting failed: {error}')
        if primary is not None:
            raise primary
        if child.returncode:
            raise RuntimeError(f'{args} exited {child.returncode}')
        return text


def cleanup_server(server, reader):
    """Attempt every owned cleanup step; callers must fail on returned errors."""
    errors = []
    if server is None:
        return errors
    try:
        if server.poll() is None:
            server.terminate()
    except OSError as error:
        errors.append(f"terminate: {error}")
    try:
        server.wait(timeout=10)
    except subprocess.TimeoutExpired:
        try:
            server.kill()
        except OSError as error:
            errors.append(f"kill: {error}")
        try:
            server.wait(timeout=10)
        except (OSError, subprocess.TimeoutExpired) as error:
            errors.append(f"wait: {error}")
    except OSError as error:
        errors.append(f"wait: {error}")
    if reader is not None:
        try:
            reader.join(timeout=5)
            if reader.is_alive():
                errors.append("server output reader did not terminate")
        except RuntimeError as error:
            errors.append(f"reader join: {error}")
    if server.stdout is not None:
        try:
            server.stdout.close()
        except OSError as error:
            errors.append(f"stdout close: {error}")
    return errors


@interruptions()
def main():
    env = dict(os.environ)
    # The caller owns target/home caches; this runner owns only this empty app directory.
    with tempfile.TemporaryDirectory(prefix="lighthouse-reverb-") as directory:
        build = checked(["cargo", "build", "--locked", "--example", "reverb_fixture",
                         "--message-format=json"], env)
        artifacts = []
        for line in build.splitlines():
            try:
                item = json.loads(line)
            except json.JSONDecodeError:
                continue
            if item.get("reason") == "compiler-artifact" and item.get("target", {}).get("name") == "reverb_fixture" and item.get("executable"):
                artifacts.append(item["executable"])
        if len(set(artifacts)) != 1:
            raise RuntimeError("Expected exactly one Cargo-reported fixture executable")
        server_env = dict(env, APP_BASE_PATH=directory, APP_ENV="local", CACHE_STORE="memory",
                          SESSION_DRIVER="memory", QUEUE_CONNECTION="sync", BROADCAST_CONNECTION="discard",
                          DB_CONNECTION="sqlite", DB_DATABASE=":memory:", OTEL_SDK_DISABLED="true",
                          REVERB_APP_ID="p3", REVERB_APP_KEY="test-key",
                          REVERB_APP_SECRET="test-signing-material", NO_COLOR="1")
        server = None
        reader = None
        pending = queue.Queue(maxsize=256)
        try:
            with launch_signals() as launch_pending:
                server = subprocess.Popen([artifacts[0], "reverb:start", "--host=127.0.0.1", "--port=0"],
                                          cwd=directory, env=server_env, stdin=subprocess.DEVNULL,
                                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                          text=True, encoding="utf-8", errors="replace", shell=False)
            raise_pending(launch_pending)
            print(json.dumps({"owned_server_pid": server.pid, "cwd": directory,
                              "cleanup_owner": "reverb-interop.py finally"}), flush=True)

            def collect():
                for line in server.stdout:
                    print("REVERB " + line, end="", flush=True)
                    try:
                        pending.put_nowait(line)
                    except queue.Full:
                        pass  # Diagnostics already captured; bounded readiness queue only.

            reader = threading.Thread(target=collect, daemon=True)
            reader.start()
            deadline = time.monotonic() + 30
            endpoint = None
            while time.monotonic() < deadline:
                if server.poll() is not None:
                    raise RuntimeError(f"Reverb exited during startup: {server.returncode}")
                try:
                    line = pending.get(timeout=.2)
                except queue.Empty:
                    continue
                found = re.search(r"ws://127\.0\.0\.1:(\d+)", line)
                if found:
                    endpoint = "http://127.0.0.1:" + found.group(1)
                    break
            if endpoint is None:
                raise TimeoutError("Native Reverb readiness exceeded 30 seconds")
            print(json.dumps({"owned_endpoint": endpoint}), flush=True)
            checked(["cargo", "test", "--locked", "--test", "subscriptions_native",
                     "real_native_reverb_delivers_queued_subscription", "--", "--ignored", "--exact",
                     "--test-threads=1"], dict(env, LIGHTHOUSE_REVERB_TEST_ENDPOINT=endpoint))
        finally:
            with cleanup_signals():
                errors = cleanup_server(server, reader)
                if server is not None:
                    print(json.dumps({"server_pid": server.pid, "waited": server.returncode is not None,
                                      "cleanup_errors": errors}), flush=True)
                if errors:
                    raise RuntimeError("; ".join(errors))


if __name__ == "__main__":
    main()
