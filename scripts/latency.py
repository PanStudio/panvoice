#!/usr/bin/env python3
"""Measure where the time goes between the end of your speech and an agent's answer.

Runs its own daemon on a free port with a throwaway state directory and project, calls it with the
headless phone in scripts/call.py, and reports the median of each stage. The installed daemon is not touched.

    uv run python scripts/latency.py --agent fake
    uv run python scripts/latency.py --agent claude --json claude.json
    uv run python scripts/latency.py --agent copilot --raw   # the agent alone, no speech

Stages of a spoken turn: vad (speech end to voice-activity stop), turn (to end of turn, with the final transcript
inside it as stt), route (to the first words sent to speech), tts and sil (to the first audible sample). first is
what the caller heard: end of speech to the first audible reply, usually a short acknowledgement. answer is the end
of speech to the first words the agent itself gave, as they go to speech synthesis.
Real agents spend real quota. A phone adds radio, its jitter buffer and its speaker path; read those from the
daemon's "phone turn" log lines during a real call.
"""

import argparse
import asyncio
import json
import os
import re
import shutil
import signal
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import wave
from datetime import datetime
from pathlib import Path

import httpx
import numpy as np

from call import UtteranceResult, run_headless_call

ROOT = Path(__file__).resolve().parents[1]
UTTERANCES = (
    "What does the add function in this project do?",
    "How many functions are in the calculator file?",
    "What would you test first in this project?",
    "Is there anything here that looks wrong to you?",
    "Which file should I read first?",
)
RAW_COMMANDS = {
    "claude": ["claude-agent-acp"],
    "codex": ["codex-acp"],
    "copilot": ["copilot", "--acp"],
    "antigravity": ["agy", "acp"],
    "fake": [sys.executable, str(ROOT / "tests" / "fake_acp.py")],
}
TURN_RE = re.compile(r"turn latency: vad=(\d+)ms turn=(\d+)ms\(st=(\d+),stt=(\d+)\) route=(\d+)ms tts=(\d+)ms sil=(\d+)ms total=(\d+)ms")
STAGES = ("vad", "turn", "smart_turn", "stt", "route", "tts", "sil", "daemon_first")
SPOKEN_RE = re.compile(r"Generating TTS \[(.*)\]")


def _when(line: str) -> float | None:
    try:
        return datetime.strptime(line[:23], "%Y-%m-%d %H:%M:%S.%f").timestamp()
    except ValueError:
        return None


def spoken_after(log: str, since: float) -> list[tuple[float, str]]:
    """(when, text) of every line the daemon sent to speech after a moment."""
    return [(at, m[1]) for line in log.splitlines() if (m := SPOKEN_RE.search(line)) and (at := _when(line)) and at >= since]


def read_turns(log: str, results: list[UtteranceResult], acks: set[str]) -> list[dict[str, float]]:
    """One record per utterance. first and answer run on the caller's clock; the stages are the daemon's own."""
    to_wall = time.time() - time.monotonic()
    stages = [(_when(line), m.groups()) for line in log.splitlines() if (m := TURN_RE.search(line))]
    turns: list[dict[str, float]] = []
    for i, result in enumerate(results):
        ended = result.speech_end_time + to_wall
        until = results[i + 1].speech_end_time + to_wall if i + 1 < len(results) else float("inf")
        turn: dict[str, float] = {}
        # A turn the daemon lost the start of logs vad=0; its stages would read as an instant reply.
        if found := next((g for at, g in stages if at and ended <= at < until and int(g[0]) > 0), None):
            turn |= dict(zip(STAGES, map(float, found), strict=True))
        if result.latency_ms is not None:
            turn["first"] = result.latency_ms
        if answer := next((at for at, text in spoken_after(log, ended) if at < until and text not in acks), None):
            turn["answer"] = (answer - ended) * 1000
        turns.append(turn)
    return turns


def median(turns: list[dict[str, float]]) -> dict[str, float]:
    keys = dict.fromkeys(k for t in turns for k in t)
    return {k: round(statistics.median(t[k] for t in turns if k in t)) for k in keys}


def make_project(root: Path) -> Path:
    project = root / "calculator"
    project.mkdir(parents=True)
    (project / "calc.py").write_text("def add(a, b):\n    return a + b\n\n\ndef divide(a, b):\n    return a / b\n")
    subprocess.run(["git", "init", "-q"], cwd=project, check=True)
    return project


def speak_utterances(count: int, out: Path) -> list[Path]:
    """The test caller's speech, in a voice no agent uses by default."""
    import ptts

    tts, paths = ptts.TTS(ptts.DEFAULT_MODEL, lang="en", quant="q8"), []
    for i in range(count):
        with tts.stream(UTTERANCES[i % len(UTTERANCES)], voice="Harper", seed=5) as audio:
            pcm = np.concatenate([np.asarray(chunk).reshape(-1) for chunk in audio])
        path = out / f"turn{i + 1}.wav"
        with wave.open(str(path), "wb") as wav:
            wav.setnchannels(1)
            wav.setsampwidth(2)
            wav.setframerate(24000)
            wav.writeframes(np.clip(pcm * 32767, -32768, 32767).astype(np.int16).tobytes())
        paths.append(path)
    return paths


class Rpc:
    """A minimal ACP client that refuses every permission, so a measured agent changes nothing."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self._proc, self._id = proc, 0
        self.first_text: float | None = None
        self.text = ""

    @classmethod
    async def spawn(cls, command: list[str], cwd: Path) -> "Rpc":
        return cls(await asyncio.create_subprocess_exec(
            *command, cwd=cwd, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL, start_new_session=True, limit=1 << 26,
        ))

    async def _send(self, message: dict) -> None:
        self._proc.stdin.write((json.dumps({"jsonrpc": "2.0", **message}) + "\n").encode())
        await self._proc.stdin.drain()

    async def call(self, method: str, params: dict, timeout: float = 120.0) -> dict:
        self._id += 1
        await self._send({"id": self._id, "method": method, "params": params})
        async with asyncio.timeout(timeout):
            while raw := await self._proc.stdout.readline():
                try:
                    msg = json.loads(raw)
                except ValueError:
                    continue
                if "method" not in msg:
                    if msg.get("id") == self._id:
                        if "error" in msg:
                            raise RuntimeError(f"{method}: {msg['error']}")
                        return msg.get("result") or {}
                elif msg["method"] == "session/request_permission":
                    await self._send({"id": msg["id"], "result": {"outcome": {"outcome": "cancelled"}}})
                elif msg.get("id") is not None:
                    await self._send({"id": msg["id"], "error": {"code": -32601, "message": "unsupported"}})
                else:
                    update = (msg.get("params") or {}).get("update") or {}
                    if update.get("sessionUpdate") == "agent_message_chunk" and (text := (update.get("content") or {}).get("text")):
                        self.first_text = self.first_text or time.monotonic()
                        self.text += text
        raise RuntimeError(f"{method}: the agent exited")

    async def initialize(self) -> dict:
        return await self.call("initialize", {
            "protocolVersion": 1, "clientInfo": {"name": "panvoice-latency", "version": "0"},
            "clientCapabilities": {"fs": {"readTextFile": False, "writeTextFile": False}, "terminal": False},
        })

    def stop(self) -> None:
        try:
            os.killpg(self._proc.pid, signal.SIGTERM)
        except ProcessLookupError:
            pass


async def measure_raw(agent: str, turns: int, project: Path) -> list[dict[str, float]]:
    """The agent with no speech around it: prompt to first streamed text, and to the end of its turn."""
    began = time.monotonic()
    rpc = await Rpc.spawn(RAW_COMMANDS[agent], project)
    try:
        await rpc.initialize()
        session = (await rpc.call("session/new", {"cwd": str(project), "mcpServers": []}))["sessionId"]
        ready, results = (time.monotonic() - began) * 1000, []
        for i in range(turns):
            text = f"{UTTERANCES[i % len(UTTERANCES)]} Answer in one or two sentences."
            rpc.first_text, rpc.text, sent = None, "", time.monotonic()
            await rpc.call("session/prompt", {"sessionId": session, "prompt": [{"type": "text", "text": text}]})
            results.append({"done": (time.monotonic() - sent) * 1000})
            print(f"[{i + 1}] {rpc.text.strip()[:160] or '(no text)'}", flush=True)  # an agent can answer with an error
            if rpc.first_text is not None:
                results[-1]["first_text"] = (rpc.first_text - sent) * 1000
        results[0]["startup"] = ready
        return results
    finally:
        rpc.stop()


async def measure_call(agent: str, turns: int, work: Path, project: Path) -> list[dict[str, float]]:
    from panvoice.voice.bridge import QUESTION_ACKS, TASK_ACKS

    with socket.create_server(("127.0.0.1", 0)) as s:
        port = s.getsockname()[1]
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PANVOICE_", "PANCODE_"))}
    env |= {"PANVOICE_DEV": "1", "PANVOICE_STATE_DIR": str(work / "state"), "PANVOICE_PROJECTS": str(project.parent)}
    if agent == "fake":
        fake = work / "fake-agent"
        fake.write_text(f"#!/bin/sh\nexec {sys.executable} {ROOT / 'tests' / 'fake_acp.py'}\n")
        fake.chmod(0o755)
        env["PANVOICE_ACP_CLAUDE"] = str(fake)
    wavs = await asyncio.to_thread(speak_utterances, turns, work)
    log_path, url, host = work / "daemon.log", f"http://127.0.0.1:{port}", None
    with log_path.open("w") as log:
        daemon = subprocess.Popen([sys.executable, "-m", "panvoice.cli", "serve", "--port", str(port)], env=env, stdout=log, stderr=log)
    try:
        async with httpx.AsyncClient(base_url=url, timeout=120) as http:
            for _ in range(600):
                try:
                    await http.get("/api/push/key")
                    break
                except httpx.TransportError:
                    if daemon.poll() is not None:
                        raise RuntimeError(f"the daemon exited:\n{log_path.read_text()[-2000:]}") from None
                    await asyncio.sleep(0.2)
            if agent == "pancode":
                host = await Rpc.spawn(["pancode", "acp", "--attach", "pair", "--cwd", str(project)], project)
                await host.initialize()
                session = (await host.call("session/new", {"cwd": str(project), "mcpServers": []}))["sessionId"]
            else:
                body = {"agent": "claude" if agent == "fake" else agent, "cwd": str(project)}
                started = await http.post("/api/agents/sessions", json=body)
                started.raise_for_status()
                session = started.json()["session_id"]

            acks = {*QUESTION_ACKS, *TASK_ACKS}

            async def settle(result: UtteranceResult) -> None:
                # The next question waits for this one's answer and for the agent to go idle: it may still be writing
                # after it has spoken, and PanVoice refuses a question then.
                since = result.speech_end_time + time.time() - time.monotonic()
                for _ in range(900):
                    if any(text not in acks for _, text in spoken_after(log_path.read_text(), since)):
                        listed = (await http.get("/api/sessions")).json()["sessions"]
                        if next((s.get("phase", "idle") for s in listed if s["id"] == session), "idle") == "idle":
                            return
                    await asyncio.sleep(0.1)

            results = await run_headless_call(url, wavs, work / "reply.wav", session=session, settle=settle, turn_silence=2.0)
        return read_turns(log_path.read_text(), results, acks)
    finally:
        if host is not None:
            host.stop()
        daemon.send_signal(signal.SIGINT)
        try:
            daemon.wait(15)
        except subprocess.TimeoutExpired:
            daemon.kill()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--agent", default="fake", choices=["fake", "pancode", "claude", "codex", "copilot", "antigravity"])
    parser.add_argument("--turns", type=int, default=5)
    parser.add_argument("--raw", action="store_true", help="time the ACP agent alone, without speech")
    parser.add_argument("--json", type=Path, help="write every turn and the medians here")
    parser.add_argument("--keep-log", type=Path, help="copy the daemon log here")
    args = parser.parse_args()
    if args.raw and args.agent == "pancode":
        parser.error("PanCode answers a call over attach; measure it without --raw")

    with tempfile.TemporaryDirectory(prefix="panvoice-latency-") as tmp:
        work = Path(tmp)
        project = make_project(work / "projects")
        if args.raw:
            turns = asyncio.run(measure_raw(args.agent, args.turns, project))
        else:
            turns = asyncio.run(measure_call(args.agent, args.turns, work, project))
        if args.keep_log and not args.raw:
            shutil.copy(work / "daemon.log", args.keep_log)
    if not turns:
        print("no turns were measured", file=sys.stderr)
        return 1
    result = {
        "agent": args.agent, "raw": args.raw, "at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "load": round(os.getloadavg()[0], 1), "cpus": os.cpu_count(), "median_ms": median(turns),
        "turns": [{k: round(v) for k, v in t.items()} for t in turns],
    }
    if args.json:
        args.json.write_text(json.dumps(result, indent=2) + "\n")
    print(f"{args.agent}{' alone' if args.raw else ''}: {len(turns)} turns, load {result['load']} on {result['cpus']} CPUs")
    for key, value in result["median_ms"].items():
        print(f"  {key:<11}{value:>7} ms")
    return 0


if __name__ == "__main__":
    sys.exit(main())
