"""Single static catalog of coding agents PanVoice connects to."""

from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class AgentSpec:
    id: str
    name: str
    call_name: str
    mode: str  # "attach" (join terminal session) or "acp" (daemon-managed subprocess)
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
        mode="attach",
        default_voice="Russell",
        command=("pancode",),
        env_override="PANVOICE_PANCODE",
        install_hint="install PanCode and add it to PATH",
        guidance="Run /attach pair in a PanCode terminal, then watch or call it from Live sessions above.",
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
