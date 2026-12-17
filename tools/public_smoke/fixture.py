"""The shared first-use fixture (examples/first-use/compose.yaml) started for a smoke check, on free loopback ports and its own project name."""
import contextlib
import secrets
import socket
import subprocess

from .core import ROOT

COMPOSE = ROOT / "examples" / "first-use" / "compose.yaml"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Fixture:
    def __init__(self, ctx):
        self.ctx = ctx
        self.project = "ptsmoke" + secrets.token_hex(3)
        self.registry_port, self.amqp_port, self.ui_port = free_port(), free_port(), free_port()
        self.registry_url = f"http://127.0.0.1:{self.registry_port}"
        self.amqp_url = f"amqp://guest:guest@127.0.0.1:{self.amqp_port}/"
        self.env = {"POLYTRANSIT_VERSION": ctx.versions.semver, "POLYTRANSIT_REGISTRY_PORT": str(self.registry_port),
                    "POLYTRANSIT_AMQP_PORT": str(self.amqp_port), "POLYTRANSIT_RABBITMQ_UI_PORT": str(self.ui_port)}

    def _compose(self, *args, name):
        return self.ctx.run(["docker", "compose", "-p", self.project, "-f", str(COMPOSE), *args], ROOT, name, env=self.env, timeout=600)

    def up(self) -> tuple[bool, str]:
        code, log = self._compose("up", "-d", "--wait", name=f"fixture-{self.project}-up")
        return code == 0, str(log)

    def down(self):
        self._compose("down", "-v", name=f"fixture-{self.project}-down")


@contextlib.contextmanager
def running(ctx):
    """Yield (fixture, error). error is empty when the fixture is up; the fixture is always torn down."""
    fx = Fixture(ctx)
    try:
        ok, log = fx.up()
        yield fx, ("" if ok else f"the first-use fixture did not start (log {log})")
    finally:
        fx.down()
