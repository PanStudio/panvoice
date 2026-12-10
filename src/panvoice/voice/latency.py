"""Per-turn voice latency observer."""

import time

from loguru import logger

from pipecat.frames.frames import (
    InterruptionFrame,
    LLMTextFrame,
    TTSAudioRawFrame,
    TranscriptionFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.observers.base_observer import BaseObserver, FramePushed


class TurnLatencyObserver(BaseObserver):
    """Logs end-of-speech -> STT -> LLM first token -> TTS first audio per turn."""

    def __init__(self) -> None:
        super().__init__(observe_every_push=False)
        self._speech_end: float | None = None
        self._stt_done: float | None = None
        self._llm_first: float | None = None
        self.last_turn: dict[str, float] | None = None

    def _reset(self) -> None:
        self._speech_end = None
        self._stt_done = None
        self._llm_first = None

    async def on_push_frame(self, data: FramePushed) -> None:
        frame = data.frame
        now = time.perf_counter()

        if isinstance(frame, (VADUserStartedSpeakingFrame, UserStartedSpeakingFrame, InterruptionFrame)):
            self._reset()
            return

        if isinstance(frame, VADUserStoppedSpeakingFrame):
            self._speech_end = now
            self._llm_first = None
            return

        if isinstance(frame, UserStoppedSpeakingFrame):
            if self._speech_end is None:
                self._speech_end = now
            return

        if isinstance(frame, TranscriptionFrame):
            if frame.text.strip():
                self._stt_done = now
            return

        if isinstance(frame, LLMTextFrame):
            if self._speech_end is not None and self._llm_first is None and frame.text.strip():
                self._llm_first = now
            return

        if isinstance(frame, TTSAudioRawFrame):
            if self._speech_end is None:
                return
            speech_end = self._speech_end
            stt_done = self._stt_done
            llm_first = self._llm_first
            self._reset()

            stt_anchor = max(speech_end, stt_done) if stt_done is not None else speech_end
            stt_ms = max(0.0, (stt_done - speech_end) * 1000) if stt_done is not None else 0.0
            llm_ms = max(0.0, (llm_first - stt_anchor) * 1000) if llm_first is not None else -1.0
            tts_ms = max(0.0, (now - llm_first) * 1000) if llm_first is not None else -1.0
            total_ms = max(0.0, (now - speech_end) * 1000)

            self.last_turn = {
                "stt_ms": stt_ms,
                "llm_first_ms": llm_ms,
                "tts_first_ms": tts_ms,
                "total_ms": total_ms,
            }
            logger.info(
                "turn latency: speech_end->stt={:.0f}ms stt->llm_first={:.0f}ms "
                "llm_first->tts_first={:.0f}ms total={:.0f}ms",
                stt_ms,
                llm_ms,
                tts_ms,
                total_ms,
            )
