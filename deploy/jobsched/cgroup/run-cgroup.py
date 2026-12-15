#!/usr/bin/python3
"""Real cgroup.kill regression with test-owned systemd clients, not real systemd.

Only the Docker CMD runs main. Client symlinks and pane mode reuse this file.
All killed cgroups and recorded process identities belong to this container.
"""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shlex
import signal
import subprocess
import sys
import time
import traceback
import uuid

ASSETS = Path("/opt/cgroup")
CURRENT = Path("/run/recall-cgroup/current.json")
CGROUPS = Path("/sys/fs/cgroup")


def identity(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()
    return {"pid": int(pid), "start": fields[19], "session": int(fields[3]),
            "cgroup": Path(f"/proc/{pid}/cgroup").read_text().strip().split("::", 1)[1]}


def live(record):
    try:
        fields = Path(f"/proc/{record['pid']}/stat").read_text().rsplit(") ", 1)[1].split()
        return fields[0] != "Z" and fields[19] == record["start"]
    except FileNotFoundError:
        return False


def read(path):
    try:
        return path.read_text()
    except FileNotFoundError:
        return ""


def atomic_json(path, record):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(record))
    temporary.replace(path)


def wait_for(description, condition, seconds=90):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(0.1)
    raise AssertionError(f"deadline waiting for {description}")


def require(condition, description):
    if not condition:
        raise AssertionError(description)
    print(f"PASS {description}", flush=True)


def outside(path, ancestor):
    return path != ancestor and not path.startswith(ancestor.rstrip("/") + "/")


def held(path):
    if not path.exists():
        return False
    with path.open("r+") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def client(name, args):
    """The placement stand-in moves its own process before exec, just once."""
    state = json.loads(CURRENT.read_text())
    with Path(state["calls"]).open("a") as stream:
        stream.write(json.dumps([name] + args) + "\n")
    if "--version" in args:
        print("systemd 249 (test-owned cgroup placement stand-in)")
        return 0
    if name == "systemctl":
        if args != ["--user", "show", "--property=Version", "--value"]:
            raise RuntimeError(f"unsupported systemctl call: {args!r}")
        print("249" if "--value" in args else "Version=249")
        return 0
    if "--help" in args:
        print("--user --scope --unit=UNIT --slice=SLICE --description=TEXT --no-ask-password")
        return 0
    command = []
    options = []
    index = 0
    while index < len(args):
        arg = args[index]
        if arg == "--":
            command = args[index + 1:]
            break
        if not arg.startswith("-"):
            command = args[index:]
            break
        options.append(arg)
        if arg in ("--unit", "--slice", "--description", "--property", "-p"):
            index += 1
            options.append(args[index])
        index += 1
    if not command or "--user" not in options or "--scope" not in options:
        raise RuntimeError(f"expected user scope and command: {args!r}")
    if not ("--slice=background.slice" in options or any(
            options[i:i+2] == ["--slice", "background.slice"] for i in range(len(options)))):
        raise RuntimeError(f"expected explicit background.slice: {args!r}")
    group = Path(state["root"]) / (state["name"] + "-placed-" + uuid.uuid4().hex + ".scope")
    group.mkdir()
    (group / "cgroup.procs").write_text(str(os.getpid()))
    atomic_json(Path(state["placement"]), {"group": str(group), "command": command})
    os.execvp(command[0], command)


def pane(state_path):
    state = json.loads(Path(state_path).read_text())
    (Path(state["victim"]) / "cgroup.procs").write_text(str(os.getpid()))
    atomic_json(Path(state["pane"]), identity(os.getpid()))
    with Path(state["output"]).open("w") as stream:
        result = subprocess.run(state["command"], stdin=subprocess.DEVNULL,
                                stdout=stream, stderr=subprocess.STDOUT)
    atomic_json(Path(state["start_result"]), {"exit": result.returncode})
    while True:
        signal.pause()


def kill_group(group):
    # Never accept the root, the harness cgroup, or an ancestor as a victim.
    if group.parent != ROOT or group == HARNESS:
        raise RuntimeError(f"refusing unowned cgroup: {group}")
    if group.exists():
        (group / "cgroup.kill").write_text("1\n")


def empty(group):
    return not group.exists() or "populated 0" in (group / "cgroup.events").read_text()


def cleanup():
    if not ROOT.exists():
        return
    groups = [p for p in ROOT.iterdir() if p.is_dir() and p != HARNESS]
    for group in groups:
        kill_group(group)
    for group in groups:
        wait_for(f"cleanup {group.name}", lambda g=group: empty(g))
        group.rmdir()
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
            if not pid:
                break
        except ChildProcessError:
            break


def scenario(name, protected, desktop=False):
    scratch = Path("/run/recall-cgroup") / name
    home = scratch / "home"
    home.mkdir(parents=True)
    state_home = home / "literal $ ${value} state"
    control = state_home / "recall/supervisor"
    victim = ROOT / (name + "-pane.scope")
    victim.mkdir()
    for tool in ("systemctl", "systemd-run"):
        link = Path("/usr/local/bin") / tool
        if protected:
            link.symlink_to(ASSETS / "run-cgroup.py")
        elif link.exists():
            raise RuntimeError("unexpected systemd client in absent-manager scenario")
    command = ["/opt/recall/bin/recall-supervise-start"]
    if desktop:
        template = (ASSETS / "recall-supervise.desktop").read_text()
        installed = template.replace("@RECALL_INSTALL_BIN_DIR@", "/opt/recall/bin")
        (scratch / "recall-supervise.desktop").write_text(installed)
        command = shlex.split(next(line[5:] for line in installed.splitlines() if line.startswith("Exec=")))
        require(command == ["/opt/recall/bin/recall-supervise-start"], "desktop Exec resolves installed start command")
    state = {"name": name, "root": str(ROOT), "victim": str(victim), "command": command}
    for key in ("calls", "placement", "pane", "output", "start_result"):
        state[key] = str(scratch / (key + ".json"))
    state_path = scratch / "scenario.json"
    atomic_json(state_path, state)
    atomic_json(CURRENT, state)
    child_env = {"PATH": "/usr/local/bin:/usr/bin:/bin", "LANG": "C.UTF-8", "HOME": str(home),
                 "XDG_STATE_HOME": str(state_home), "XDG_CONFIG_HOME": str(home / "config"),
                 "XDG_DATA_HOME": str(home / "data"), "XDG_RUNTIME_DIR": str(scratch / "runtime"),
                 "DBUS_SESSION_BUS_ADDRESS": "unix:path=" + str(scratch / "bus")}
    launcher = subprocess.Popen([sys.executable, __file__, "pane", str(state_path)], env=child_env)
    try:
        wait_for("start command result", lambda: Path(state["start_result"]).exists())
        require(json.loads(Path(state["start_result"]).read_text())["exit"] == 0, f"{name}: start command succeeds")
        print(read(Path(state["output"])), flush=True)
        log_path = control / "loop.log"
        match = wait_for("loop identity in owned log", lambda: re.search(r"started \(pid (\d+)\)", read(log_path)))
        loop = identity(int(match[1]))
        victim_process = json.loads(Path(state["pane"]).read_text())
        require(live(loop) and loop["session"] == loop["pid"] and held(control / "loop.lock"),
                f"{name}: detached original loop holds lock")
        print(f"IDENTITIES {name}: pane={victim_process} original_loop={loop}", flush=True)

        def supervisor(exclude=None):
            records = [json.loads(line) for line in read(home / "supervisors.jsonl").splitlines()]
            for record in reversed(records):
                descendant_path = home / f"descendant-{record['pid']}.json"
                if record != exclude and live(record) and descendant_path.exists():
                    descendant = json.loads(descendant_path.read_text())
                    if live(descendant) and f"launched recall supervise run (pid {record['pid']})" in read(log_path):
                        return record, descendant
            return None

        current, descendant = wait_for("initial supervisor and descendant", supervisor)

        def relaunch(previous):
            require(live(previous), f"{name}: supervisor identity checked before SIGKILL")
            os.kill(previous["pid"], signal.SIGKILL)
            fresh, child = wait_for("identity-distinct supervisor relaunch", lambda: supervisor(previous))
            log = read(log_path)
            exit_line = re.search(rf"supervisor \(pid {previous['pid']}\).*backoff [^\n]+", log)
            launch_line = f"launched recall supervise run (pid {fresh['pid']})"
            require(exit_line is not None and exit_line.start() < log.index(launch_line)
                    and live(loop) and held(control / "loop.lock"),
                    f"{name}: same loop logs supervisor exit/backoff before relaunch")
            print(f"RELAUNCH {name}: {previous} -> {fresh}; descendant={child}", flush=True)
            return fresh, child

        current, descendant = relaunch(current)
        print(f"KILL {name}: writing 1 to {victim}/cgroup.kill", flush=True)
        kill_group(victim)
        wait_for("victim identity dead and cgroup unpopulated", lambda: not live(victim_process) and empty(victim))
        launcher.wait(timeout=60)
        require(not live(victim_process) and empty(victim), f"{name}: actual victim cgroup.kill took effect")
        if protected:
            # This assertion runs after the kill, so baseline failure is behavioral.
            require(live(loop) and held(control / "loop.lock") and live(current) and live(descendant),
                    f"{name}: ORIGINAL loop, lock, supervisor and descendant survive pane kill")
            require(all(outside(record["cgroup"], victim_process["cgroup"])
                        for record in (loop, current, descendant)), f"{name}: survivors outside victim subtree")
            require(Path(state["placement"]).exists(), f"{name}: launch actually routed through placement client")
            relaunch(current)
        else:
            wait_for("degraded loop/supervisor death and free lock", lambda: not live(loop)
                     and not live(current) and not live(descendant) and not held(control / "loop.lock"))
            output = read(Path(state["output"]))
            require("cgroup isolation is unavailable" in output,
                    f"{name}: absent-manager fallback warns about cgroup exposure")
            require(loop["cgroup"] == victim_process["cgroup"], f"{name}: degraded fallback inherited victim cgroup")
    finally:
        print(f"LOG {name}:\n{read(control / 'loop.log')}", flush=True)
        print(f"CLIENT CALLS {name}:\n{read(Path(state['calls']))}", flush=True)
        cleanup()
        launcher.wait(timeout=60)
        for tool in ("systemctl", "systemd-run"):
            link = Path("/usr/local/bin") / tool
            if link.is_symlink() and link.resolve() == (ASSETS / "run-cgroup.py").resolve():
                link.unlink()


def main():
    global ROOT, HARNESS
    if os.getpid() != 1:
        raise RuntimeError("container-only fixture must be PID 1; refusing host cgroup operations")
    print("EVIDENCE: real cgroup.kill; test-owned systemd clients, no real systemd", flush=True)
    print((ASSETS / "source.txt").read_text(), flush=True)
    for asset in (Path("/opt/recall/bin/recall-supervise-start"), Path("/opt/recall/bin/recall-supervise-loop"),
                  ASSETS / "recall-supervise.desktop"):
        print(f"SHA256 {asset.name} {hashlib.sha256(asset.read_bytes()).hexdigest()}", flush=True)
    ROOT = CGROUPS / ("recall-regression-" + uuid.uuid4().hex)
    ROOT.mkdir()
    HARNESS = ROOT / "harness.scope"
    HARNESS.mkdir()
    (HARNESS / "cgroup.procs").write_text("1")
    CURRENT.parent.mkdir(parents=True)
    failures = []
    try:
        for name, protected, desktop in (("manual", True, False), ("desktop", True, True), ("fallback", False, False)):
            try:
                scenario(name, protected, desktop)
            except Exception as error:
                failures.append(name)
                print(f"FAIL {name}: {error}", flush=True)
                traceback.print_exc()
    finally:
        cleanup()
        (CGROUPS / "cgroup.procs").write_text("1")
        HARNESS.rmdir()
        ROOT.rmdir()
    return not failures


if __name__ == "__main__":
    name = Path(sys.argv[0]).name
    if name in ("systemctl", "systemd-run"):
        sys.exit(client(name, sys.argv[1:]))
    if sys.argv[1:2] == ["pane"]:
        pane(sys.argv[2])
    passed = False
    try:
        passed = main()
    except Exception:
        traceback.print_exc()
    print("RECALL-CGROUP: PASS" if passed else "RECALL-CGROUP: FAIL", flush=True)
    sys.exit(0 if passed else 1)
