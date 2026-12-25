#!/usr/bin/env python3
"""Self-test for how run-tests-altool.py gets onto the TestRunnerHub.

On a loaded runner the hub connection may not come up within a single short
attempt; `--transport auto` then falls back to `al runtests`, which the server
may refuse for its tool version, for every codeunit. Pinned here:

  * the initial connection gets three attempts of 60s before any fallback;
  * one attempt really is bounded, including a WebSocket upgrade that is
    never answered;
  * a version refusal stops at the first codeunit, red, with a clear message;
  * a real test failure still reddens the run, and every codeunit still runs.

Needs no BC and no `al`. Run: python3 scripts/test-hub-connect-retry.py
"""

import contextlib
import importlib.util
import io
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("altool", os.path.join(_HERE, "run-tests-altool.py"))
altool = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(altool)

VERSION_REFUSAL = """Sending request to http://localhost:7049/BC/dev/metadata
This AL extension version for Visual Studio Code cannot be used with the specified server.
Please update the AL extension from the Visual Studio Code marketplace."""

REAL_TEST_FAILURE = """Test run completed: 0 passed, 1 failed, 0 skipped.

Results:
  FAIL RecordRef_Reset_ClearsFilters (88ms)
Assert.AreEqual failed. Expected: <5>. Actual: <3>."""


class _FakeSocketThing:
    def close(self):
        pass

    def invoke(self, *a, **k):
        pass


@contextlib.contextmanager
def _patched(**replacements):
    saved = {name: getattr(altool, name) for name in replacements}
    for name, value in replacements.items():
        setattr(altool, name, value)
    try:
        yield
    finally:
        for name, value in saved.items():
            setattr(altool, name, value)


def _run_hub(failures_before_success):
    """Drive the REAL run_codeunits_via_hub with a connection that fails N times."""
    attempts = []

    def connect(hub_http_base, ws_base, auth_header, company, attempt_timeout=None):
        attempts.append(attempt_timeout)
        if len(attempts) <= failures_before_success:
            raise TimeoutError("timed out waiting for WebSocket message")
        return _FakeSocketThing(), _FakeSocketThing()

    def run_one(hub, run, cuid, per_deadline, codeunit_timeout_seconds):
        run.results.append(("PASS", "T", 1, ""))

    error = None
    runs = []
    with _patched(_hub_connect=connect, _run_one_codeunit_on_hub=run_one,
                  HUB_CONNECT_RETRY_PAUSE_SECONDS=0), \
            contextlib.redirect_stdout(io.StringIO()):
        try:
            runs = altool.run_codeunits_via_hub(
                [1, 2], "http://localhost", "BC", 7049, None, "u", "p",
                time.monotonic() + 1800, 600)
        except (ConnectionError, OSError, TimeoutError) as ex:
            error = ex
    return attempts, runs, error


def _run_main(al_output, al_returncode):
    """Drive the REAL main() in --transport auto with a hub that never comes up."""
    al_calls = []

    class _Completed:
        stdout = al_output
        returncode = al_returncode

    def fake_al(cmd, **kwargs):
        al_calls.append(cmd[2])
        return _Completed()

    def no_hub(*a, **k):
        raise TimeoutError("timed out waiting for WebSocket message")

    out = io.StringIO()
    real_run, real_argv = subprocess.run, sys.argv
    with tempfile.NamedTemporaryFile(suffix=".app") as app:
        sys.argv = ["run-tests-altool.py", "--app", app.name, "--company", "C",
                    "--transport", "auto"]
        subprocess.run = fake_al
        try:
            with _patched(discover_test_codeunits=lambda path, spans: [50000, 50001, 50002],
                          probe_test_running_support=lambda *a: (True, "ok"),
                          run_codeunits_via_hub=no_hub), \
                    contextlib.redirect_stdout(out):
                rc = altool.main()
        finally:
            subprocess.run, sys.argv = real_run, real_argv
    return rc, al_calls, out.getvalue()


def _times_out_quickly(action):
    start = time.monotonic()
    try:
        action()
    except (ConnectionError, OSError, TimeoutError):
        return time.monotonic() - start < 5
    return False


def main() -> int:
    failures = []

    def check(label, cond):
        if cond:
            print(f"  PASS  {label}")
        else:
            print(f"  FAIL  {label}")
            failures.append(label)

    print("hub connection attempts:")
    attempts, runs, error = _run_hub(failures_before_success=1)
    check("first attempt expired, second succeeds: the hub runs the suite",
          error is None and len(runs) == 2 and all(r.results and not r.error for r in runs))
    check("it took two attempts, each with a 60s budget",
          len(attempts) == 2 and all(a is not None and 55 < a <= 60 for a in attempts))

    attempts, runs, error = _run_hub(failures_before_success=99)
    check("three expired attempts, then the error reaches the fallback",
          len(attempts) == 3 and isinstance(error, TimeoutError))

    print("\none attempt is bounded (server accepts and never answers):")
    with socket.socket() as silent:
        silent.bind(("127.0.0.1", 0))
        silent.listen(8)
        port = silent.getsockname()[1]
        check("negotiate",
              _times_out_quickly(lambda: altool._hub_connect(
                  f"http://127.0.0.1:{port}/BC/dev/TestRunnerHub",
                  f"ws://127.0.0.1:{port}/BC/dev/TestRunnerHub",
                  "Basic x", None, attempt_timeout=0.5)))
        # A thread guard: before the fix this read had no timeout at all.
        check("WebSocket upgrade",
              _bounded_in_thread(lambda: altool._WebSocketClient(
                  f"ws://127.0.0.1:{port}/x", {}, connect_timeout=0.5).connect()))

    print("\nfallback refused by the server:")
    rc, al_calls, out = _run_main(VERSION_REFUSAL, 1)
    check("the run is red", rc == 1)
    check("al is called for the first codeunit only", al_calls == ["50000"])
    check("the message says why", "incompatible with this server" in out)
    check("the other codeunits are reported as not run",
          "3 codeunit error(s)" in out and "ERROR codeunit 50002: not run" in out)

    print("\na real test failure:")
    rc, al_calls, out = _run_main(REAL_TEST_FAILURE, 1)
    check("the run is red", rc == 1)
    check("every codeunit still runs", al_calls == ["50000", "50001", "50002"])
    check("the failures are counted", "3 failed" in out)

    if failures:
        print(f"\n{len(failures)} check(s) failed: {failures}")
        return 1
    print("\nall checks passed")
    return 0


def _bounded_in_thread(action):
    result = []
    worker = threading.Thread(target=lambda: result.append(_times_out_quickly(action)), daemon=True)
    worker.start()
    worker.join(5)
    return result == [True]


if __name__ == "__main__":
    sys.exit(main())
