"""Per-turn voice latency: one log line whose stages add up to what scripts/call.py measures."""

import time

import numpy as np
from loguru import logger

from pipecat.frames.frames import (
    FunctionCallsStartedFrame,
    InputAudioRawFrame,
    InterruptionFrame,
    LLMFullResponseEndFrame,
    LLMTextFrame,
    MetricsFrame,
    TTSAudioRawFrame,
    TTSStartedFrame,
    TranscriptionFinalizedFrame,
    TranscriptionFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.metrics.metrics import TurnMetricsData
from pipecat.observers.base_observer import BaseObserver, FramePushed

from panvoice.voice.services import LLMTimingsMetricsData, ToolCallStartedDeltaFrame

SPEECH_THRESHOLD = 250  # the int16 level scripts/call.py uses for speech


def _audible(audio: bytes) -> tuple[int, int, int] | None:
    """(first, last, total) sample indexes at or above the speech threshold, or None for silence."""
    pcm = np.frombuffer(audio[: len(audio) & ~1], dtype=np.int16)
    idx = np.flatnonzero(np.abs(pcm.astype(np.int32)) >= SPEECH_THRESHOLD)
    return (int(idx[0]), int(idx[-1]), pcm.size) if idx.size else None


class TurnLatencyObserver(BaseObserver):
    """Times each turn from the user's last audible sample to the bot's first audible sample."""

    def __init__(self) -> None:
        super().__init__(observe_every_push=False)
        self._heard: float | None = None  # when the latest audible input sample was spoken
        self._t: dict[str, float] = {}  # this turn's marks: end, vad, turn, stt, llm, tool_done, tts, byte
        self._tool = ""
        self._silent = 0  # silent TTS samples before the first audible one
        self._smart_turn_ms = 0.0
        self._timings: LLMTimingsMetricsData | None = None
        self._done: dict[str, float] | None = None  # a measured turn waiting for its LLM timings

    def _flush(self) -> None:
        if self._done is None:
            return
        ms, self._done = self._done, None
        llm = f"{ms['llm']:.0f}ms"
        if (tm := self._timings) is not None:
            queue = max(0.0, (tm.ttft_ms or ms["llm"]) - tm.prompt_ms)
            llm += f"(queue={queue:.0f},model={tm.prompt_ms:.0f},cache={tm.cache_n}/{tm.cache_n + tm.prompt_n})"
        agg = f"{ms['agg']:.0f}ms"
        if self._tool:
            json_ms = f",json={ms['json']:.0f}ms" if "json" in ms else ""
            agg += f"({self._tool}{json_ms})"
        logger.info(
            f"turn latency: vad={ms['vad']:.0f}ms turn={ms['turn']:.0f}ms(st={self._smart_turn_ms:.0f},stt={ms['stt']:.0f}) "
            f"llm={llm} agg={agg} tts={ms['tts']:.0f}ms sil={ms['sil']:.0f}ms total={ms['total']:.0f}ms"
        )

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
        llm = t.get("llm", turn)
        anchor = max(llm, t.get("tts", llm))
        spans = {
            "vad": vad - t["end"],
            "turn": turn - vad,
            "llm": llm - turn,
            "agg": anchor - llm,
            "tts": t["byte"] - anchor,
            "sil": audible - t["byte"],
        }
        ms = {k: max(0.0, v * 1000.0) for k, v in spans.items()}
        ms["total"] = sum(ms.values())
        ms["stt"] = max(0.0, (t["stt"] - vad) * 1000.0) if "stt" in t else 0.0
        if "tool_done" in t and "llm" in t:
            ms["json"] = max(0.0, (t["tool_done"] - t["llm"]) * 1000.0)
        t.clear()
        self._done = ms
        if self._timings is not None:
            self._flush()

    async def on_push_frame(self, data: FramePushed) -> None:
        frame, now, t = data.frame, time.perf_counter(), self._t
        match frame:
            case InputAudioRawFrame():
                bounds = _audible(frame.audio)
                if bounds is not None and frame.sample_rate:
                    self._heard = now - (bounds[2] - 1 - bounds[1]) / frame.sample_rate
            case VADUserStartedSpeakingFrame() | UserStartedSpeakingFrame() | InterruptionFrame():
                self._flush()
                t.clear()
            case VADUserStoppedSpeakingFrame():
                stop = float(getattr(frame, "stop_secs", 0.0) or 0.0)
                heard = self._heard is not None and 0.0 <= now - self._heard <= stop + 0.5
                t.clear()
                t.update(vad=now, end=self._heard if heard else now - stop)
                self._tool, self._silent, self._timings = "", 0, None
            case MetricsFrame():
                for item in frame.data:
                    if isinstance(item, TurnMetricsData):
                        self._smart_turn_ms = float(item.e2e_processing_time_ms)
                    elif isinstance(item, LLMTimingsMetricsData):
                        self._timings = item
                        self._flush()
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
            case ToolCallStartedDeltaFrame():
                if "llm" not in t:
                    t["llm"], self._tool = now, frame.tool_name
            case FunctionCallsStartedFrame():
                t.setdefault("tool_done", now)
                t.setdefault("llm", now)
                if not self._tool and frame.function_calls:
                    self._tool = frame.function_calls[0].function_name
            case LLMTextFrame() if frame.text.strip():
                t.setdefault("llm", now)
            case LLMFullResponseEndFrame():
                self._flush()
            case TTSStartedFrame():
                t.setdefault("tts", now)
            case TTSAudioRawFrame():
                self._first_audio(frame, now)
