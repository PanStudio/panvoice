"""Per-turn voice latency: one log line whose stages add up to what scripts/call.py measures."""

import time

import numpy as np
from loguru import logger

from pipecat.frames.frames import (
    InputAudioRawFrame,
    InterruptionFrame,
    MetricsFrame,
    TTSAudioRawFrame,
    TTSSpeakFrame,
    TranscriptionFinalizedFrame,
    TranscriptionFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.metrics.metrics import TurnMetricsData
from pipecat.observers.base_observer import BaseObserver, FramePushed

SPEECH_THRESHOLD = 250  # the int16 level scripts/call.py uses for speech


def _audible(audio: bytes) -> tuple[int, int, int] | None:
    """(first, last, total) sample indexes at or above the speech threshold, or None for silence."""
    pcm = np.frombuffer(audio[: len(audio) & ~1], dtype=np.int16)
    idx = np.flatnonzero(np.abs(pcm.astype(np.int32)) >= SPEECH_THRESHOLD)
    return (int(idx[0]), int(idx[-1]), pcm.size) if idx.size else None


class TurnLatencyObserver(BaseObserver):
    """Times each turn from the user's last audible sample to the bot's first audible sample.

    Stages: vad (speech end to VAD stop), turn (VAD stop to end of turn, with smart-turn and the final
    transcript inside it), route (end of turn to the router's first speech: a decision, a talk clause or
    the say ack), tts (that speech to its first audio byte), sil (leading silence in that audio).
    """

    def __init__(self) -> None:
        super().__init__(observe_every_push=False)
        self._heard: float | None = None  # when the latest audible input sample was spoken
        self._t: dict[str, float] = {}  # this turn's marks: end, vad, stt, turn, route, byte
        self._silent = 0  # silent TTS samples before the first audible one
        self._smart_turn_ms = 0.0

    def _first_audio(self, frame: TTSAudioRawFrame, now: float) -> None:
        t = self._t
        t.setdefault("byte", now)
        bounds = _audible(frame.audio)
        if bounds is None:
            self._silent += len(frame.audio) // 2
            return
        rate = frame.sample_rate or 24000
        audible = max(t["byte"] + (self._silent + bounds[0]) / rate, now + bounds[0] / rate)
        vad = t["vad"]
        turn = max(vad, t.get("turn", vad))
        route = max(turn, t.get("route", turn))
        spans = {"vad": vad - t["end"], "turn": turn - vad, "route": route - turn, "tts": t["byte"] - route, "sil": audible - t["byte"]}
        ms = {k: max(0.0, v * 1000.0) for k, v in spans.items()}
        stt = max(0.0, (t["stt"] - vad) * 1000.0) if "stt" in t else 0.0
        t.clear()
        logger.info(
            f"turn latency: vad={ms['vad']:.0f}ms turn={ms['turn']:.0f}ms(st={self._smart_turn_ms:.0f},stt={stt:.0f}) "
            f"route={ms['route']:.0f}ms tts={ms['tts']:.0f}ms sil={ms['sil']:.0f}ms total={sum(ms.values()):.0f}ms"
        )

    async def on_push_frame(self, data: FramePushed) -> None:
        frame, now, t = data.frame, time.perf_counter(), self._t
        match frame:
            case InputAudioRawFrame():
                bounds = _audible(frame.audio)
                if bounds is not None and frame.sample_rate:
                    self._heard = now - (bounds[2] - 1 - bounds[1]) / frame.sample_rate
            case VADUserStartedSpeakingFrame() | UserStartedSpeakingFrame() | InterruptionFrame():
                t.clear()
            case VADUserStoppedSpeakingFrame():
                stop = float(getattr(frame, "stop_secs", 0.0) or 0.0)
                heard = self._heard is not None and 0.0 <= now - self._heard <= stop + 0.5
                t.clear()
                t.update(vad=now, end=self._heard if heard else now - stop)
                self._silent = 0
            case MetricsFrame():
                for item in frame.data:
                    if isinstance(item, TurnMetricsData):
                        self._smart_turn_ms = float(item.e2e_processing_time_ms)
            case TranscriptionFrame() if frame.text.strip():
                t["stt"] = now
            case TranscriptionFinalizedFrame():
                t["stt"] = now
            case UserStoppedSpeakingFrame():
                t["turn"] = now
                t.setdefault("vad", now)
                t.setdefault("end", now)
            case _ if "end" not in t:
                return
            case TTSSpeakFrame():
                t.setdefault("route", now)
            case TTSAudioRawFrame():
                self._first_audio(frame, now)
