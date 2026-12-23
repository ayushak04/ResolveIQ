"""Run the fixed PostgreSQL acceptance suite on a privately owned disposable target."""
import json
import os
import secrets
import signal
import subprocess
import sys

from scripts.disposable.docker import Docker
from scripts.disposable.isolation import (BASELINE, FILES, ROOT, SUPPLEMENT, SUPPLEMENT_IDS, Scratch,
                                          baseline_ids, clean_env, image_pin, require)
from scripts.disposable.worker import HEAD, STAGES

BOOT = (
    "import os,sys; sys.path.insert(0,os.getcwd()); "
    "from scripts.disposable.worker import main; sys.exit(main())"
)
NAMES = ("isolation", "environment", *STAGES)
CLEANUP_FAILURE = 8


def child(scratch, env, password, port, system):
    scratch.check()
    payload = dict(token=scratch.token, password=password, port=port, system=system,
                   source_sha256=scratch.record["source_sha256"])
    # No URL, password or test selector on the command line.
    result = subprocess.run(
        [sys.executable, "-I", "-B", "-c", BOOT, "--no-working-snapshot"],
        input=json.dumps(payload).encode(), capture_output=True, env=env, cwd=scratch.source, timeout=900,
    )
    progress, evidence = json.loads(result.stdout)
    require(isinstance(progress, list) and progress == list(STAGES[:len(progress)]))
    require((result.returncode == 0) == (progress == list(STAGES)))
    # Validate the child response before rendering any of its fields.
    verified = evidence.get("verified", 0)
    require(type(verified) is int and 0 <= verified <= 1_000_000)
    if "migration" in progress:
        require(verified >= 3)
        print("PostgreSQL 16 cluster, database and role verified on", verified, "connections. Head", HEAD)
    if evidence.get("blocked"):
        print("Isolation guard blocked access")
        require(result.returncode != 0)
    counts = evidence.get("counts", {})
    for module, total in {**BASELINE, SUPPLEMENT: len(SUPPLEMENT_IDS)}.items():
        stage = "supplemental" if module == SUPPLEMENT else "baseline"
        passed = counts.get(module, 0)
        require(type(passed) is int and 0 <= passed <= total)
        if stage in progress:
            require(passed == total)
        if module in counts:
            print(module, f"{passed}/{total}")
    if evidence.get("problem") in ("error", "failure", "skip"):
        require(result.returncode != 0)
        key = evidence.get("case")
        if key in set(baseline_ids(scratch.source)) | SUPPLEMENT_IDS:
            print(evidence["problem"], key)
    if evidence.get("location"):
        name, line = evidence["location"]
        require(name in FILES and type(line) is int and 0 < line <= 1_000_000)
        print("Failure location", name, "line", line)
    return progress


def verify(env, root=ROOT):
    token = secrets.token_hex(16)
    password = secrets.token_hex(32)
    scratch = docker = None
    completed = []
    code = 0
    print("Disposable verification run", token, flush=True)
    try:
        pin = image_pin(env)
        scratch = Scratch(token)
        scratch.prepare(root)
        isolated = clean_env(scratch.home, env)
        completed.append("isolation")
        docker = Docker(scratch, isolated, pin)
        port, system = docker.start(password)
        completed.append("environment")
        completed.extend(child(scratch, isolated, password, port, system))
        require(len(completed) == len(NAMES))
    except (KeyboardInterrupt, SystemExit):
        code = 130
    except Exception:
        code = 2 + len(completed)
        if code == 3:
            print("Environment failure during", docker.operation if docker else "CLI selection")
    finally:
        try:
            if docker is not None:
                docker.cleanup()
        except BaseException:
            code = CLEANUP_FAILURE
            print("Docker cleanup incomplete during", docker.operation)
        try:
            if scratch is not None:
                scratch.remove(keep_manifest=code == CLEANUP_FAILURE)
        except BaseException:
            code = CLEANUP_FAILURE
        if code == CLEANUP_FAILURE:
            print("Cleanup uncertain. Inspect only the private temp folder for run", token)
            if scratch is not None:
                print("Recovery folder", scratch.path.name)
    for index, name in enumerate(NAMES):
        if name in completed:
            state = {"baseline": "passed 61/61", "supplemental": "passed 4/4"}.get(name, "passed")
        else:
            state = "incomplete" if index == len(completed) else "not run"
        print(name, state)
    print("cleanup", "uncertain" if code == CLEANUP_FAILURE else "complete")
    print("exit", code)
    return code


def interrupted(*_):
    raise KeyboardInterrupt


if __name__ == "__main__":
    if sys.argv[1:]:
        sys.exit("No arguments supported. Use python -m scripts.verify_disposable_postgres")
    signal.signal(signal.SIGTERM, interrupted)
    raise SystemExit(verify(os.environ))
