"""Single static catalog of coding agents PanVoice connects to."""

from __future__ import annotations

from dataclasses import dataclass
import os
from pathlib import Path
import re
import shutil

_ENV_SHEBANG_RE = re.compile(rb"#!\s*\S*/env\s+(?:-S\s+)?([^\s=]+)")


@dataclass(frozen=True)
class AgentSpec:
    id: str
    name: str
    call_name: str
    mode: str  # "host" (PanCode host CLI + attach), "attach" (join only), or "acp" (daemon-managed subprocess)
    default_voice: str
    command: tuple[str, ...]
    env_override: str
    install_hint: str
    required_mode: str | None = None
    guidance: str = ""


AGENTS: tuple[AgentSpec, ...] = (
    AgentSpec(
        id="pancode",
        name="PanCode",
        call_name="Panos",
        mode="host",
        default_voice="Russell",
        command=("pancode",),
        env_override="PANVOICE_PANCODE",
        install_hint="install PanCode and add it to PATH",
        guidance="Start a new PanCode session in an allowed project, or watch a live session above after /attach pair.",
    ),
    AgentSpec(
        id="claude",
        name="Claude Code",
        call_name="Claude Code",
        mode="acp",
        default_voice="Hadley",
        command=("claude-agent-acp",),
        env_override="PANVOICE_ACP_CLAUDE",
        install_hint="npm install -g @agentclientprotocol/claude-agent-acp",
        required_mode="default",
    ),
    AgentSpec(
        id="codex",
        name="Codex",
        call_name="Codex",
        mode="acp",
        default_voice="Miles",
        command=("codex-acp",),
        env_override="PANVOICE_ACP_CODEX",
        install_hint="npm install -g @agentclientprotocol/codex-acp",
        required_mode="read-only",
    ),
)

AGENTS_BY_ID: dict[str, AgentSpec] = {spec.id: spec for spec in AGENTS}
ACP_AGENTS: dict[str, AgentSpec] = {spec.id: spec for spec in AGENTS if spec.mode == "acp"}


def runtime_path(program: str, path: str) -> tuple[str, str | None]:
    """The PATH that runs `program`, and the interpreter it needs when none can be found.

    A service's PATH often lacks a node that a version manager adds to the shell. npm links a global command
    into <prefix>/lib/node_modules, beside the <prefix>/bin/node it was installed with, so the link leads there.
    """
    if (found := shutil.which(program, path=path)) is None:
        return path, None
    try:
        with open(found, "rb") as script:
            match = _ENV_SHEBANG_RE.match(script.readline(256))
    except OSError:
        return path, None
    if match is None or shutil.which(name := match.group(1).decode(errors="replace"), path=path):
        return path, None
    for parent in Path(found).resolve().parents:
        if shutil.which(name, path=str(parent / "bin")):
            return os.pathsep.join([path, str(parent / "bin")]), None  # last, so it shadows nothing
    return path, name


def missing_runtime(spec: AgentSpec, name: str) -> str:
    return f"{spec.name} needs {name}, and PanVoice cannot find it. Install {name}, then run panvoice install --force in a shell that has it."
