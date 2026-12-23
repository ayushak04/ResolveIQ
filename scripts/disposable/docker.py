"""Local Docker CLI only. No Compose, pulls, inherited contexts or host mounts."""
import json
import os
import re
import shutil
import subprocess
import time

from .isolation import require

IMAGE = "postgres:16-alpine"
LABEL = "io.resolveiq.disposable"
DATA = "/var/lib/postgresql/data"
LOCAL = "npipe:////./pipe/docker_engine" if os.name == "nt" else "unix:///var/run/docker.sock"
NETWORK = ("Id", "Name", "Labels", "Driver", "Containers")
CONTAINER = ("Id", "Name", "Config.Labels", "Image", "State.Running", "HostConfig.NetworkMode",
             "HostConfig.Mounts", "HostConfig.Binds", "Mounts", "NetworkSettings.Networks",
             "NetworkSettings.Ports", "HostConfig.PortBindings", "HostConfig.PublishAllPorts")


def identifier(value):
    require(re.fullmatch("[0-9a-f]{64}", value))
    return value


class Docker:
    def __init__(self, scratch, env, image):
        self.scratch, self.env, self.image = scratch, env, image
        self.token = scratch.token
        self.role = "rq_" + self.token
        self.container_name = "rq-pg-" + self.token
        self.network_name = "rq-net-" + self.token
        self.engine = self.network = self.container = None
        self.uncertain = False
        self.operation = "locate CLI"
        self.binary = shutil.which("docker.exe" if os.name == "nt" else "docker")
        require(self.binary and os.path.isabs(self.binary))

    def cli(self, *args, password=None, probe=False):
        # Only fixed operation names may reach diagnostics, never command arguments.
        self.operation = ("readiness" if probe else "read cluster ID") if args[0] == "exec" else (
            "engine identity" if args[0] == "info" else " ".join(args[:2]))
        self.scratch.owned()
        require(not (self.scratch.home / "config.json").exists())
        env = self.env.copy()
        if password is not None:
            env["POSTGRES_PASSWORD"] = password
        result = subprocess.run(
            [self.binary, "--config", str(self.scratch.home), "--host", LOCAL, *args],
            stdin=subprocess.DEVNULL, capture_output=True, timeout=10, cwd=self.scratch.home, env=env,
        )
        if probe:
            require(result.returncode in (0, 1, 2))
            return result.returncode == 0
        require(result.returncode == 0)
        return result.stdout.decode("utf8").strip()

    def engine_id(self):
        value = self.cli("info", "--format", "{{.ID}}|{{.OSType}}")
        identity, system = value.split("|")
        require(system == "linux" and re.fullmatch("[A-Za-z0-9:-]{8,128}", identity))
        return identity

    def call(self, *args, **kwargs):
        require(self.engine_id() == self.engine)
        return self.cli(*args, **kwargs)

    def inspect(self, kind, identity, fields):
        # Never capture Config.Env, logs or a full Docker inventory.
        template = "[" + ",".join("{{json ." + field + "}}" for field in fields) + "]"
        data = json.loads(self.call(kind, "inspect", "--format", template, identifier(identity)))
        actual, name, labels, *rest = data
        expected = self.network_name if kind == "network" else "/" + self.container_name
        require(actual == identity and name == expected and labels[LABEL] == self.token)
        return rest

    def members(self):
        driver, members = self.inspect("network", self.network, NETWORK)
        require(driver == "bridge")
        return set((members or {}).keys())

    def check_container(self, running=False, *, before_start=False):
        image, active, mode, mounts, binds, attached, networks, ports, requested, publish_all = self.inspect(
            "container", self.container, CONTAINER)
        require(image == self.image and mode in (self.network, self.network_name))
        require(not binds and len(mounts) == 1 and mounts[0]["Type"] == "tmpfs" and mounts[0]["Target"] == DATA)
        require(all(m["Type"] == "tmpfs" and m["Destination"] == DATA for m in attached or ()))
        if before_start:
            # Check the requested publication before the engine can expose it.
            require(active is False and publish_all is False and set(requested) == {"5432/tcp"})
            mapping, = requested["5432/tcp"]
            require(mapping["HostIp"] == "127.0.0.1" and mapping["HostPort"] in ("", "0"))
        if active:
            require(len(networks) == 1 and next(iter(networks.values()))["NetworkID"] == self.network)
        if running:
            require(active is True and self.members() == {self.container})
            require(set(ports) == {"5432/tcp"})
            binding, = ports["5432/tcp"]
            port = int(binding["HostPort"])
            require(binding["HostIp"] == "127.0.0.1" and 1024 <= port <= 65535)
            return port

    def create(self, kind, *args, **kwargs):
        self.scratch.save(pending=kind)
        # If interrupted after submission, a name alone cannot prove ownership.
        self.uncertain = True
        identity = identifier(self.call(kind, "create", *args, **kwargs))
        setattr(self, kind, identity)
        self.scratch.save(pending=None, **{kind: identity})
        self.uncertain = False

    def start(self, password):
        self.engine = self.engine_id()
        require(self.call("image", "inspect", "--format", "{{.Id}}|{{.Os}}", IMAGE) == self.image + "|linux")
        # An unhandled image VOLUME would create a persistent anonymous volume.
        volumes = json.loads(self.call("image", "inspect", "--format", "{{json .Config.Volumes}}", self.image))
        require(isinstance(volumes, dict) and set(volumes) == {DATA})
        self.scratch.save(engine=self.engine, image=self.image, labels={LABEL: self.token}, network_name=self.network_name,
                          container_name=self.container_name)
        require(not self.call("network", "ls", "--filter", "name=" + self.network_name, "-q"))
        require(not self.call("container", "ls", "-aq", "--filter", "name=" + self.container_name))
        label = LABEL + "=" + self.token
        self.create("network", "--driver", "bridge", "--label", label, self.network_name)
        require(not self.members())
        self.create("container", "--pull", "never", "--restart", "no", "--name", self.container_name,
                    "--label", label, "--network", self.network, "--publish", "127.0.0.1::5432/tcp",
                    "--mount", f"type=tmpfs,destination={DATA},tmpfs-size=1073741824",
                    "--env", "POSTGRES_USER=" + self.role, "--env", "POSTGRES_DB=postgres",
                    "--env", "POSTGRES_HOST_AUTH_METHOD=scram-sha-256", "--env", "LC_ALL=C",
                    "--env", "POSTGRES_PASSWORD", self.image, password=password)
        self.check_container(before_start=True)
        self.call("container", "start", self.container)
        port = self.check_container(running=True)
        self.scratch.save(port=port)
        deadline = time.monotonic() + 60
        for _ in range(30):
            require(time.monotonic() < deadline)
            if self.call("exec", self.container, "pg_isready", "-q", "-h", "127.0.0.1", "-U", self.role,
                         "-d", "postgres", "-t", "2", probe=True):
                break
            time.sleep(1)
        else:
            raise TimeoutError
        require(time.monotonic() < deadline)
        control = self.call("exec", "--user", "postgres", self.container, "pg_controldata", DATA)
        system, = re.findall(r"^Database system identifier:\s*([0-9]{1,20})\s*$", control, re.MULTILINE)
        require(self.check_container(running=True) == port)
        self.scratch.save(system=system)
        return port, system

    def cleanup(self):
        if self.container:
            require(self.members() <= {self.container})
            self.check_container()
            self.call("container", "rm", "--force", self.container)
            require(not self.call("container", "ls", "-aq", "--filter", "id=" + self.container))
        if self.network:
            require(not self.members())
            self.call("network", "rm", self.network)
            require(not self.call("network", "ls", "-q", "--filter", "id=" + self.network))
        require(not self.uncertain)
