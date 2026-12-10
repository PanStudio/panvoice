"""Lemonade speech-to-text services plus env configuration."""

from collections.abc import Callable
from dataclasses import dataclass
import os
import re
from urllib.parse import quote, urlsplit, urlunsplit

from loguru import logger

from pipecat.frames.frames import (
    Frame,
    StartFrame,
    TranscriptionFinalizedFrame,
    TranscriptionFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.openai.stt import OpenAIRealtimeSTTService, OpenAISTTService
from pipecat.services.stt_service import STTService
from pipecat.transcriptions.language import Language
from pipecat.utils.time import time_now_iso8601
from pipecat.utils.types import assert_given
from websockets.protocol import State

from panvoice.line import Target
from panvoice.voice.turns import fix_vocabulary, session_files

DEFAULT_LEMONADE_URL = "http://127.0.0.1:13305/api/v1"
LEMONADE_STT_SAMPLE_RATE = 16000
LEMONADE_TTS_SAMPLE_RATE = 24000
_LEMONADE_API_KEY = "lemonade"
# Moonshine holds back its last ~300 ms until more audio arrives; 350 ms of silence flushes it.
_SEGMENT_FLUSH = bytes(LEMONADE_STT_SAMPLE_RATE * 2 * 350 // 1000)
_MOONSHINE_SILENCE_MS = 500

_TOOL_TAG_PATTERNS = (
    re.compile(r"<\|call:.*?\|>", re.DOTALL),
    re.compile(r"<\|tool_call\|>.*?(?:<\|/tool_call\|>|$)", re.DOTALL),
    re.compile(r"<tool_call>.*?(?:</tool_call>|$)", re.DOTALL),
    re.compile(r"<function=[^>]*>.*?(?:</function>|$)", re.DOTALL),
    re.compile(r"<\|[^|]*\|>"),
)
_TOOL_INVOCATION_START_RE = re.compile(
    r'\b(?:brief|ask|say|interrupt|approve|answer_question)\s*[\{\(]'
    r'|\{\s*"name"\s*:\s*"(?:brief|ask|say|interrupt|approve|answer_question)"'
)
_MARKDOWN_DECORATION_RE = re.compile(r"```.*?```|`([^`]*)`|\*\*([^*]+)\*\*|__([^_]+)__", re.DOTALL)


def lemonade_realtime_url(lemonade_url: str) -> str:
    """Derive Lemonade's /realtime WebSocket URL from its OpenAI-compatible HTTP base URL."""
    parts = urlsplit(lemonade_url)
    scheme = "wss" if parts.scheme == "https" else "ws"
    return urlunsplit((scheme, parts.netloc, "/realtime", "", ""))


def _strip_balanced_tool_calls(text: str) -> str:
    while match := _TOOL_INVOCATION_START_RE.search(text):
        start = match.start()
        open_idx = match.end() - 1
        opener = text[open_idx]
        if opener not in ("{", "("):
            open_idx = text.find("{", start)
            opener = "{"
        closer = "}" if opener == "{" else ")"
        depth = 0
        end = len(text)
        for idx in range(open_idx, len(text)):
            ch = text[idx]
            if ch == opener:
                depth += 1
            elif ch == closer:
                depth -= 1
                if depth == 0:
                    end = idx + 1
                    break
        text = text[:start] + text[end:]
    return text


async def sanitize_spoken_text(text: str, _text_type: str = "*") -> str:
    """Strip leaked tool-call markup and markdown decoration before TTS synthesis."""
    cleaned = text
    for pattern in _TOOL_TAG_PATTERNS:
        cleaned = pattern.sub("", cleaned)
    cleaned = _strip_balanced_tool_calls(cleaned)

    def _unwrap_md(match: re.Match[str]) -> str:
        return next((group for group in match.groups() if group is not None), "")

    cleaned = _MARKDOWN_DECORATION_RE.sub(_unwrap_md, cleaned)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


@dataclass(frozen=True)
class VoiceSettings:
    lemonade_url: str = DEFAULT_LEMONADE_URL

    @classmethod
    def from_env(cls) -> "VoiceSettings":
        return cls(
            lemonade_url=os.environ.get("PANVOICE_LEMONADE_URL") or DEFAULT_LEMONADE_URL,
        )


class LemonadeRealtimeSTTService(OpenAIRealtimeSTTService):
    """Streaming 16 kHz transcription over Lemonade's OpenAI-compatible /realtime WebSocket."""

    def __init__(
        self,
        *,
        base_url: str,
        model: str,
        api_key: str = _LEMONADE_API_KEY,
        language: Language = Language.EN,
        target: Target | None = None,
        **kwargs,
    ):
        super().__init__(
            api_key=api_key,
            base_url=base_url,
            turn_detection=False,
            # A safety net only: every commit ends in a finalized transcript, which ends the turn first.
            ttfs_p99_latency=1.5,
            settings=OpenAIRealtimeSTTService.Settings(
                model=model,
                language=language,
            ),
            **kwargs,
        )
        self._vad_speaking = False
        self._awaiting_final = False
        self._target = target
        self._session_files: Callable[[str], str] = lambda text: text

    async def start(self, frame: StartFrame):
        await super().start(frame)
        if self._target is not None:
            self.create_task(self._learn_session_files(self._target), "session-files")

    async def _learn_session_files(self, target: Target):
        self._session_files = await session_files(target)

    @property
    def send_sample_rate(self) -> int:
        # Lemonade /realtime reads 16 kHz PCM; OpenAI's 24 kHz default slows speech by 1.5x.
        return LEMONADE_STT_SAMPLE_RATE

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        if not self._server_vad_enabled:
            if isinstance(frame, VADUserStartedSpeakingFrame):
                self._vad_speaking = True
                self._awaiting_final = False
                await super().process_frame(frame, direction)
                return
            if isinstance(frame, VADUserStoppedSpeakingFrame):
                self._vad_speaking = False
                self._awaiting_final = True
                await super(OpenAIRealtimeSTTService, self).process_frame(frame, direction)
                # No commit: a commit answers at once with a transcript missing its last words, then
                # again with all of them. Silence makes Moonshine close the segment itself, exactly once.
                await self._send_audio(_SEGMENT_FLUSH)
                return
        await super().process_frame(frame, direction)

    async def _connect_websocket(self):
        try:
            if self._websocket and self._websocket.state is State.OPEN:
                return
            self._session_ready = False
            model = assert_given(self._settings.model)
            url = f"{self._base_url}?model={quote(str(model))}"
            self._websocket = await self._websocket_connect(
                uri=url,
                additional_headers={"Authorization": f"Bearer {self._api_key}"},
            )
            await self._call_event_handler("on_connected")
        except Exception as exc:
            await self.push_error(
                error_msg=f"Error connecting to Lemonade Realtime STT: {exc}",
                exception=exc,
            )
            self._websocket = None

    async def _send_session_update(self):
        # Moonshine closes a segment only once our VAD stop (0.2 s of silence) plus the flush pass this.
        await self._ws_send(
            {
                "type": "session.update",
                "session": {
                    "model": self._settings.model,
                    "turn_detection": {"silence_duration_ms": _MOONSHINE_SILENCE_MS},
                },
            }
        )

    async def _send_audio(self, audio: bytes):
        if not self._session_ready:
            return
        await super()._send_audio(audio)

    async def _handle_speech_started(self, evt: dict):
        if self._server_vad_enabled:
            await super()._handle_speech_started(evt)

    async def _handle_speech_stopped(self, evt: dict):
        if self._server_vad_enabled:
            await super()._handle_speech_stopped(evt)

    async def _handle_transcription_delta(self, evt: dict):
        # Drop late Moonshine deltas after VAD stop so they never interrupt a turn in flight.
        if not self._server_vad_enabled and not self._vad_speaking:
            return
        await super()._handle_transcription_delta(evt)

    async def _handle_transcription_completed(self, evt: dict):
        # After our VAD stopped, the next completed segment is the last one: its transcript is final.
        finalized, self._awaiting_final = self._awaiting_final, False
        if not self._server_vad_enabled and not self._vad_speaking and not finalized:
            return
        transcript = fix_vocabulary(self._session_files(evt.get("transcript", "").strip()))
        if not transcript:
            if finalized:
                await self.push_frame(TranscriptionFinalizedFrame())
            return
        await self.emit_stt_usage_metrics()
        frame = TranscriptionFrame(
            transcript,
            self._user_id,
            time_now_iso8601(),
            result=evt,
        )
        frame.finalized = finalized
        await self.push_frame(frame)
        await self._handle_transcription_trace(transcript, True)


STT_MODELS = {"moonshine": "Moonshine-Medium-Streaming", "whisper": "whisper-v3-turbo-FLM"}


def create_stt(settings: VoiceSettings, target: Target | None = None) -> STTService:
    engine = os.environ.get("PANVOICE_STT_ENGINE") or "moonshine"
    if engine not in STT_MODELS:
        logger.warning("Unknown PANVOICE_STT_ENGINE {!r}; using moonshine", engine)
        engine = "moonshine"
    model = os.environ.get("PANVOICE_STT_MODEL") or STT_MODELS[engine]
    if engine == "whisper":
        # Whole-utterance HTTP transcription: the most accurate, but 1 to 5 s on a shared NPU.
        return OpenAISTTService(
            api_key=_LEMONADE_API_KEY,
            base_url=settings.lemonade_url,
            settings=OpenAISTTService.Settings(model=model, language=Language.EN),
            ttfs_p99_latency=2.0,
        )
    return LemonadeRealtimeSTTService(
        api_key=_LEMONADE_API_KEY,
        base_url=lemonade_realtime_url(settings.lemonade_url),
        model=model,
        language=Language.EN,
        target=target,
    )
