#!/usr/bin/env python3
"""Headless WebRTC phone for testing PanVoice end to end.

POSTs an SDP offer to /api/offer, streams one or more WAV utterances at
real-time pace as the microphone track, records the returned audio to a WAV,
and prints voice-to-voice latency (end of input speech to first non-silent
output sample) for each utterance.
"""

import argparse
import asyncio
import fractions
import json
import sys
import time
import wave
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path

import av
import httpx
import numpy as np
from aiortc import RTCPeerConnection, RTCSessionDescription
from aiortc.mediastreams import AUDIO_PTIME, AudioStreamTrack, MediaStreamError

SAMPLE_RATE = 48000
FRAME_SAMPLES = int(AUDIO_PTIME * SAMPLE_RATE)  # 960 samples = 20ms at 48kHz


@dataclass(frozen=True)
class UtteranceResult:
    path: Path
    speech_end_time: float
    first_reply_time: float | None

    @property
    def latency_ms(self) -> float | None:
        if self.first_reply_time is None:
            return None
        return (self.first_reply_time - self.speech_end_time) * 1000.0


def load_wav_pcm(path: Path, sample_rate: int = SAMPLE_RATE) -> np.ndarray:
    """Decode any WAV into mono 16-bit signed PCM at sample_rate."""
    resampler = av.AudioResampler(format="s16", layout="mono", rate=sample_rate)
    chunks: list[np.ndarray] = []
    with av.open(str(path)) as container:
        for frame in container.decode(audio=0):
            for out in resampler.resample(frame):
                chunks.append(out.to_ndarray().reshape(-1))
        for out in resampler.resample(None):
            chunks.append(out.to_ndarray().reshape(-1))
    if not chunks:
        raise ValueError(f"No audio samples decoded from {path}")
    return np.concatenate(chunks).astype(np.int16, copy=False)


def find_last_speech_sample(pcm: np.ndarray, threshold: int) -> int:
    """Index just past the last sample whose magnitude meets threshold."""
    non_silent = np.flatnonzero(np.abs(pcm.astype(np.int32)) >= threshold)
    if non_silent.size == 0:
        return len(pcm)
    return int(non_silent[-1]) + 1


class MicTrack(AudioStreamTrack):
    """Real-time 48kHz mono s16 microphone track driven by queued PCM utterances."""

    kind = "audio"

    def __init__(self) -> None:
        super().__init__()
        self._start: float | None = None
        self._timestamp = 0
        self._queue: deque[tuple[np.ndarray, int, asyncio.Future[float]]] = deque()
        self._current: tuple[np.ndarray, int, asyncio.Future[float]] | None = None
        self._offset = 0
        self._silence = np.zeros(FRAME_SAMPLES, dtype=np.int16)

    def queue_utterance(self, pcm: np.ndarray, speech_end_sample: int) -> asyncio.Future[float]:
        future: asyncio.Future[float] = asyncio.get_running_loop().create_future()
        self._queue.append((pcm, speech_end_sample, future))
        return future

    async def recv(self) -> av.AudioFrame:
        if self.readyState != "live":
            raise MediaStreamError

        if self._start is None:
            self._start = time.monotonic()
            self._timestamp = 0
        else:
            self._timestamp += FRAME_SAMPLES
            wait = self._start + (self._timestamp / SAMPLE_RATE) - time.monotonic()
            if wait > 0:
                await asyncio.sleep(wait)

        now = time.monotonic()
        samples = self._next_chunk(now)
        frame = av.AudioFrame.from_ndarray(samples.reshape(1, -1), format="s16", layout="mono")
        frame.pts = self._timestamp
        frame.sample_rate = SAMPLE_RATE
        frame.time_base = fractions.Fraction(1, SAMPLE_RATE)
        return frame

    def _next_chunk(self, now: float) -> np.ndarray:
        if self._current is None and self._queue:
            self._current = self._queue.popleft()
            self._offset = 0

        if self._current is None:
            return self._silence

        pcm, speech_end_sample, end_future = self._current
        start_offset = self._offset
        end_offset = min(start_offset + FRAME_SAMPLES, len(pcm))
        chunk = pcm[start_offset:end_offset]
        if len(chunk) < FRAME_SAMPLES:
            padded = np.zeros(FRAME_SAMPLES, dtype=np.int16)
            padded[: len(chunk)] = chunk
            chunk = padded

        self._offset = end_offset
        if not end_future.done() and end_offset >= speech_end_sample:
            offset_in_frame = max(0, speech_end_sample - start_offset)
            end_future.set_result(now + offset_in_frame / SAMPLE_RATE)

        if self._offset >= len(pcm):
            if not end_future.done():
                end_future.set_result(now + (end_offset - start_offset) / SAMPLE_RATE)
            self._current = None
            self._offset = 0

        return chunk

    def stop(self) -> None:
        if self._current is not None and not self._current[2].done():
            self._current[2].cancel()
        for _, _, fut in self._queue:
            if not fut.done():
                fut.cancel()
        self._queue.clear()
        super().stop()


class CallRecorder:
    """Receives remote audio frames, writes PCM to WAV, and tracks speech/silence."""

    def __init__(self, threshold: int) -> None:
        self._threshold = threshold
        self._resampler = av.AudioResampler(format="s16", layout="mono", rate=SAMPLE_RATE)
        self._chunks: list[bytes] = []
        self._last_speech_time: float | None = None
        self._reply_future: asyncio.Future[float] | None = None
        self._task: asyncio.Task | None = None
        self.track_ready = asyncio.Event()

    def attach(self, track) -> None:
        self.track_ready.set()
        self._task = asyncio.create_task(self._consume(track))

    def arm_reply(self) -> asyncio.Future[float]:
        fut: asyncio.Future[float] = asyncio.get_running_loop().create_future()
        self._reply_future = fut
        return fut

    def disarm_reply(self) -> None:
        self._reply_future = None

    @property
    def last_speech_time(self) -> float | None:
        return self._last_speech_time

    async def wait_for_silence(self, duration: float, timeout: float) -> bool:
        deadline = time.monotonic() + timeout
        start = time.monotonic()
        while True:
            now = time.monotonic()
            if now >= deadline:
                return False
            ref = self._last_speech_time if self._last_speech_time is not None else start
            remaining = duration - (now - ref)
            if remaining <= 0:
                return True
            await asyncio.sleep(min(0.05, remaining, deadline - now))

    async def _consume(self, track) -> None:
        try:
            while True:
                frame = await track.recv()
                now = time.monotonic()
                for out in self._resampler.resample(frame):
                    pcm = out.to_ndarray().reshape(-1).astype(np.int16, copy=False)
                    self._chunks.append(pcm.tobytes())
                    if np.any(np.abs(pcm.astype(np.int32)) >= self._threshold):
                        self._last_speech_time = now
                        if self._reply_future is not None and not self._reply_future.done():
                            self._reply_future.set_result(now)
                            self._reply_future = None
        except MediaStreamError:
            pass
        except asyncio.CancelledError:
            pass

    async def stop(self) -> None:
        if self._task is not None and not self._task.done():
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    def write_wav(self, path: Path) -> int:
        raw = b"".join(self._chunks)
        path.parent.mkdir(parents=True, exist_ok=True)
        with wave.open(str(path), "wb") as wf:
            wf.setnchannels(1)
            wf.setsampwidth(2)
            wf.setframerate(SAMPLE_RATE)
            wf.writeframes(raw)
        return len(raw) // 2


async def run_headless_call(
    url: str,
    wav_paths: list[Path],
    out_path: Path,
    *,
    session: str,
    host: str | None = None,
    threshold: int = 250,
    turn_silence: float = 2.5,
    reply_timeout: float = 30.0,
    lead_in: float = 1.5,
    connect_timeout: float = 15.0,
    settle: Callable[[UtteranceResult], Awaitable[None]] | None = None,
) -> list[UtteranceResult]:
    """Call a session and speak each WAV in turn; settle(result) can hold the next one until the last is answered."""
    utterances = [(p, load_wav_pcm(p)) for p in wav_paths]

    pc = RTCPeerConnection()
    mic = MicTrack()
    recorder = CallRecorder(threshold=threshold)
    connected = asyncio.Event()
    failed = asyncio.Event()

    # Audio transceiver must be index 0 to match Pipecat SmallWebRTCConnection.
    pc.addTrack(mic)
    dc = pc.createDataChannel("chat")

    @pc.on("track")
    def on_track(track):
        if track.kind == "audio":
            recorder.attach(track)

    @pc.on("connectionstatechange")
    def on_state():
        if pc.connectionState == "connected":
            connected.set()
        elif pc.connectionState in ("failed", "closed"):
            failed.set()

    try:
        offer = await pc.createOffer()
        await pc.setLocalDescription(offer)

        payload: dict[str, str] = {"sdp": pc.localDescription.sdp, "type": pc.localDescription.type, "session": session}
        if host is not None:
            payload["host"] = host

        async with httpx.AsyncClient(timeout=connect_timeout) as client:
            resp = await client.post(f"{url.rstrip('/')}/api/offer", json=payload)
            resp.raise_for_status()
            answer = resp.json()

        await pc.setRemoteDescription(RTCSessionDescription(sdp=answer["sdp"], type=answer["type"]))

        conn_task = asyncio.create_task(connected.wait())
        fail_task = asyncio.create_task(failed.wait())
        done, pending = await asyncio.wait(
            {conn_task, fail_task},
            timeout=connect_timeout,
            return_when=asyncio.FIRST_COMPLETED,
        )
        for task in pending:
            task.cancel()
        if failed.is_set() or not connected.is_set():
            raise RuntimeError(f"WebRTC connection did not reach connected (state={pc.connectionState})")

        # Wait briefly for the remote audio track and any opening greeting to settle.
        try:
            await asyncio.wait_for(recorder.track_ready.wait(), timeout=2.0)
        except TimeoutError:
            pass
        if lead_in > 0:
            await asyncio.sleep(lead_in)
            if recorder.last_speech_time is not None:
                await recorder.wait_for_silence(turn_silence, reply_timeout)

        results: list[UtteranceResult] = []
        for idx, (path, pcm) in enumerate(utterances, start=1):
            speech_end_sample = find_last_speech_sample(pcm, threshold)
            t_end = await mic.queue_utterance(pcm, speech_end_sample)

            reply_fut = recorder.arm_reply()
            try:
                t_reply = await asyncio.wait_for(reply_fut, timeout=reply_timeout)
            except TimeoutError:
                recorder.disarm_reply()
                t_reply = None

            result = UtteranceResult(path=path, speech_end_time=t_end, first_reply_time=t_reply)
            results.append(result)
            if result.latency_ms is not None:
                print(f"[{idx}] {path.name}: {result.latency_ms:.0f} ms", flush=True)
                await recorder.wait_for_silence(turn_silence, reply_timeout)
            else:
                print(f"[{idx}] {path.name}: timeout ({reply_timeout:.1f}s)", flush=True)
            if settle is not None:
                await settle(result)
                await recorder.wait_for_silence(turn_silence, reply_timeout)

        return results
    finally:
        mic.stop()
        await recorder.stop()
        if dc.readyState == "open":
            try:
                dc.send(json.dumps({"type": "hangup"}))
                await asyncio.sleep(0.08)
            except Exception:
                pass
        await pc.close()
        total_samples = recorder.write_wav(out_path)
        duration_s = total_samples / SAMPLE_RATE
        print(f"recorded {duration_s:.2f}s -> {out_path}", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description="Headless WebRTC phone for PanVoice.")
    parser.add_argument("wavs", nargs="+", type=Path, help="Input WAV utterance file(s)")
    parser.add_argument("--url", default="http://127.0.0.1:8765", help="Daemon base URL")
    parser.add_argument("-o", "--out", type=Path, default=Path("/tmp/panvoice_reply.wav"), help="Recorded reply WAV path")
    parser.add_argument("--session", required=True, help="Session to call: a PanCode session ID or one PanVoice started")
    parser.add_argument("--host", help="SSH host of a PanCode session on another machine")
    parser.add_argument("--threshold", type=int, default=250, help="Int16 non-silent sample threshold")
    parser.add_argument("--turn-silence", type=float, default=2.5, help="Seconds of silence marking end of reply")
    parser.add_argument("--reply-timeout", type=float, default=30.0, help="Seconds to wait for reply per utterance")
    parser.add_argument("--lead-in", type=float, default=1.5, help="Initial settle seconds before first utterance")
    args = parser.parse_args()

    asyncio.run(
        run_headless_call(
            args.url,
            args.wavs,
            args.out,
            session=args.session,
            host=args.host,
            threshold=args.threshold,
            turn_silence=args.turn_silence,
            reply_timeout=args.reply_timeout,
            lead_in=args.lead_in,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
