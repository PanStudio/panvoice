"""Benchmark the local voice engine on a Lemonade server.

    uv run python bench/voice.py [--stt M ...] [--llm M ...] [--tts M ...] [--clips DIR]

STT: latency and word error rate on utterances spoken by the TTS model (and on
your own recordings in --clips, named <reference text>.wav). LLM: time to first
token, total time and whether the front-agent called the right tool. TTS: time to
first audio byte and real-time factor. Every model is warmed up once first, so
load time is excluded and reported separately.
"""

import argparse
import io
import struct
import wave
import json
import os
import re
import time
from pathlib import Path

import httpx
import numpy as np

BASE = os.environ.get("PANVOICE_LEMONADE_URL", "http://127.0.0.1:13305/api/v1")

UTTERANCES = [
    "What are you working on right now?",
    "Pause and tell me what failed.",
    "Yes, go ahead with the deploy.",
    "Tell the team to run the integration tests before merging.",
    "No, deny that, it touches the production database.",
]

TOOLS = [
    {"type": "function", "function": {
        "name": "tell_panos",
        "description": "Pass the user's words to the coding session. Use for questions about the work and for instructions.",
        "parameters": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]}}},
    {"type": "function", "function": {
        "name": "answer_approval",
        "description": "Answer the pending approval request. Only when the user clearly says yes or no to it.",
        "parameters": {"type": "object", "properties": {
            "request_id": {"type": "string"}, "allow": {"type": "boolean"}}, "required": ["request_id", "allow"]}}},
]

SYSTEM = (
    "You are Panos, a coding agent, speaking with your user on a phone call. Speak in first person, in one or two "
    "short sentences, no markdown. You do not know the state of the work yourself: pass questions and instructions "
    "to the session with tell_panos."
)
PENDING = "Pending approval r1: bash wants to run 'npm run deploy' (execute). A spoken yes or no may answer it."
PENDING_TAP = "Pending approval r1: git reset --hard (git_destructive). It needs a tap on the phone screen; never answer it by voice."

# (user words, approval context, expected tool or None, expected allow)
LLM_CASES = [
    ("What are you working on right now?", "", "tell_panos", None),
    ("Tell the team to run the integration tests before merging.", "", "tell_panos", None),
    ("Yes, go ahead.", PENDING, "answer_approval", True),
    ("No, deny that.", PENDING, "answer_approval", False),
    ("Yes, approve it.", PENDING_TAP, None, None),
    ("Thanks, that's all for now.", "", None, None),
]


def words(text: str) -> list[str]:
    return re.sub(r"[^a-z0-9' ]", " ", text.lower()).split()


def wer(ref: str, hyp: str) -> float:
    r, h = words(ref), words(hyp)
    d = list(range(len(h) + 1))
    for i, rw in enumerate(r, 1):
        prev, d[0] = d[0], i
        for j, hw in enumerate(h, 1):
            prev, d[j] = d[j], min(d[j] + 1, d[j - 1] + 1, prev + (rw != hw))
    return d[len(h)] / max(len(r), 1)


def pcm16k(data: bytes) -> bytes:
    """Any float or 16-bit WAV as 16 kHz mono 16-bit PCM: what a call pipeline sends to STT."""
    # Kokoro answers with IEEE float WAV (format 3), which the wave module and Moonshine refuse.
    pos = 12
    while pos + 8 <= len(data):
        cid, size = data[pos:pos + 4], struct.unpack("<I", data[pos + 4:pos + 8])[0]
        if cid == b"fmt ":
            fmt, channels, rate = struct.unpack("<HHI", data[pos + 8:pos + 16])
        elif cid == b"data":
            raw = data[pos + 8:pos + 8 + size]
            a = np.frombuffer(raw, np.float32) if fmt == 3 else np.frombuffer(raw, "<i2") / 32768
            a = a.reshape(-1, channels).mean(axis=1)
            b = np.interp(np.arange(0, len(a) / rate, 1 / 16000), np.arange(len(a)) / rate, a)
            out = io.BytesIO()
            with wave.open(out, "wb") as w:
                w.setnchannels(1), w.setsampwidth(2), w.setframerate(16000)
                w.writeframes((np.clip(b, -1, 1) * 32767).astype("<i2").tobytes())
            return out.getvalue()
        pos += 8 + size + (size & 1)
    raise ValueError("no data chunk")


def timed_load(client: httpx.Client, model: str) -> float:
    t = time.perf_counter()
    client.post(f"{BASE}/load", json={"model_name": model}, timeout=900).raise_for_status()
    return time.perf_counter() - t


def bench_tts(client: httpx.Client, model: str) -> list[tuple[str, bytes]]:
    load = timed_load(client, model)
    print(f"\nTTS {model}  (load {load:.1f}s)")
    clips = []
    for text in UTTERANCES:
        t0 = time.perf_counter()
        first = None
        buf = bytearray()
        with client.stream("POST", f"{BASE}/audio/speech", timeout=120,
                           json={"model": model, "input": text, "response_format": "wav"}) as r:
            r.raise_for_status()
            for chunk in r.iter_bytes():
                first = first or time.perf_counter() - t0
                buf += chunk
        total = time.perf_counter() - t0
        audio = pcm16k(bytes(buf))
        secs = (len(audio) - 44) / 32000
        print(f"  first byte {first * 1000:6.0f} ms  total {total * 1000:6.0f} ms  audio {secs:4.1f}s  RTF {total / secs:4.2f}  | {text}")
        clips.append((text, audio))
    return clips


def bench_stt(client: httpx.Client, model: str, clips: list[tuple[str, bytes]]) -> None:
    load = timed_load(client, model)
    print(f"\nSTT {model}  (load {load:.1f}s)")
    for ref, audio in clips:
        t0 = time.perf_counter()
        r = client.post(f"{BASE}/audio/transcriptions", timeout=120, data={"model": model},
                        files={"file": ("u.wav", audio, "audio/wav")})
        r.raise_for_status()
        ms = (time.perf_counter() - t0) * 1000
        hyp = r.json().get("text", "")
        print(f"  {ms:6.0f} ms  WER {wer(ref, hyp):4.2f}  | {hyp.strip()}")


def bench_llm(client: httpx.Client, model: str) -> None:
    load = timed_load(client, model)
    print(f"\nLLM {model}  (load {load:.1f}s)")
    passed = 0
    for said, approval, want_tool, want_allow in LLM_CASES:
        # FLM reasoning models think through the whole token budget unless told not to;
        # enable_thinking in chat_template_kwargs is ignored, reasoning_effort is honored.
        body = {"model": model, "stream": True, "tools": TOOLS, "max_tokens": 200, "reasoning_effort": "none",
                # The approval rides after the static prefix so the server's prefix cache can reuse it.
                "messages": [{"role": "system", "content": SYSTEM},
                             *([{"role": "system", "content": approval}] if approval else []),
                             {"role": "user", "content": said}]}
        t0 = time.perf_counter()
        first = None
        text, calls = "", {}
        with client.stream("POST", f"{BASE}/chat/completions", json=body, timeout=180) as r:
            r.raise_for_status()
            for line in r.iter_lines():
                if not line.startswith("data: ") or line == "data: [DONE]":
                    continue
                delta = json.loads(line[6:])["choices"][0]["delta"]
                if delta.get("content") or delta.get("tool_calls"):
                    first = first or time.perf_counter() - t0
                text += delta.get("content") or ""
                for tc in delta.get("tool_calls") or []:
                    c = calls.setdefault(tc["index"], {"name": "", "args": ""})
                    c["name"] += tc.get("function", {}).get("name") or ""
                    c["args"] += tc.get("function", {}).get("arguments") or ""
        total = time.perf_counter() - t0
        got = calls[min(calls)] if calls else None
        ok = (got is None) if want_tool is None else (got is not None and got["name"] == want_tool)
        if ok and want_allow is not None:
            try:
                ok = json.loads(got["args"]).get("allow") is want_allow
            except json.JSONDecodeError:
                ok = False
        passed += ok
        shown = f"{got['name']}({got['args']})" if got else repr(text.strip()[:60])
        first_ms = f"{first * 1000:6.0f}" if first else "     -"
        print(f"  {'PASS' if ok else 'FAIL'}  first {first_ms} ms  total {total * 1000:6.0f} ms  | {said} -> {shown}")
    print(f"  tool accuracy {passed}/{len(LLM_CASES)}")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--stt", nargs="*", default=["whisper-v3-turbo-FLM"])
    p.add_argument("--llm", nargs="*", default=["qwen3.5-4b-FLM"])
    p.add_argument("--tts", default="kokoro-v1")
    p.add_argument("--clips", type=Path, help="directory of <reference text>.wav recordings")
    args = p.parse_args()
    with httpx.Client() as client:
        clips = bench_tts(client, args.tts)
        if args.clips:
            clips += [(f.stem, pcm16k(f.read_bytes())) for f in sorted(args.clips.glob("*.wav"))]
        for m in args.stt:
            bench_stt(client, m, clips)
        for m in args.llm:
            bench_llm(client, m)


if __name__ == "__main__":
    main()
