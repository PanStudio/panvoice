"""Lemonade OpenAI-compatible STT, LLM, and TTS services plus env configuration."""

from collections.abc import AsyncGenerator
from dataclasses import dataclass
import os
import re
import time
from urllib.parse import quote, urlsplit, urlunsplit

from loguru import logger
from openai import APIError, AsyncOpenAI

from pipecat.adapters.llm.services.open_ai_adapter import OpenAILLMInvocationParams
from pipecat.frames.frames import (
    ErrorFrame,
    Frame,
    TTSAudioRawFrame,
    TranscriptionFinalizedFrame,
    TranscriptionFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.openai.llm import OpenAILLMService
from pipecat.services.openai.stt import OpenAIRealtimeSTTService
from pipecat.services.settings import TTSSettings
from pipecat.services.tts_service import TTSService
from pipecat.transcriptions.language import Language
from pipecat.utils.time import time_now_iso8601
from pipecat.utils.types import assert_given
from websockets.protocol import State

DEFAULT_LEMONADE_URL = "http://127.0.0.1:13305/api/v1"
DEFAULT_STT_MODEL = "Moonshine-Medium-Streaming"
DEFAULT_LLM_MODEL = "Gemma-4-26B-A4B-it-MTP-GGUF"
DEFAULT_TTS_MODEL = "kokoro-v1"
DEFAULT_TTS_VOICE = "am_michael"
LEMONADE_STT_SAMPLE_RATE = 16000
LEMONADE_TTS_SAMPLE_RATE = 24000
_LEMONADE_API_KEY = "lemonade"

_TOOL_TAG_PATTERNS = (
    re.compile(r"<\|call:.*?\|>", re.DOTALL),
    re.compile(r"<\|tool_call\|>.*?(?:<\|/tool_call\|>|$)", re.DOTALL),
    re.compile(r"<tool_call>.*?(?:</tool_call>|$)", re.DOTALL),
    re.compile(r"<function=[^>]*>.*?(?:</function>|$)", re.DOTALL),
    re.compile(r"<\|[^|]*\|>"),
)
_TOOL_INVOCATION_START_RE = re.compile(
    r'\b(?:tell_panos|answer_approval)\s*[\{\(]|\{\s*"name"\s*:\s*"(?:tell_panos|answer_approval)"'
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
    stt_model: str = DEFAULT_STT_MODEL
    llm_model: str = DEFAULT_LLM_MODEL
    tts_model: str = DEFAULT_TTS_MODEL
    tts_voice: str = DEFAULT_TTS_VOICE

    @classmethod
    def from_env(cls) -> "VoiceSettings":
        return cls(
            lemonade_url=os.environ.get("PANVOICE_LEMONADE_URL") or DEFAULT_LEMONADE_URL,
            stt_model=os.environ.get("PANVOICE_STT_MODEL") or DEFAULT_STT_MODEL,
            llm_model=os.environ.get("PANVOICE_LLM_MODEL") or DEFAULT_LLM_MODEL,
            tts_model=os.environ.get("PANVOICE_TTS_MODEL") or DEFAULT_TTS_MODEL,
            tts_voice=os.environ.get("PANVOICE_TTS_VOICE") or DEFAULT_TTS_VOICE,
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
        **kwargs,
    ):
        super().__init__(
            api_key=api_key,
            base_url=base_url,
            turn_detection=False,
            ttfs_p99_latency=0.4,
            settings=OpenAIRealtimeSTTService.Settings(
                model=model,
                language=language,
            ),
            **kwargs,
        )
        self._commit_pending = False
        self._turn_transcribed = False
        self._last_transcript = ""
        self._last_transcript_at = 0.0

    @property
    def send_sample_rate(self) -> int:
        # Lemonade /realtime reads 16 kHz PCM; OpenAI's 24 kHz default slows speech by 1.5x.
        return LEMONADE_STT_SAMPLE_RATE

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        if not self._server_vad_enabled:
            if isinstance(frame, VADUserStartedSpeakingFrame):
                self._turn_transcribed = False
                self._commit_pending = False
                await super().process_frame(frame, direction)
                return
            if isinstance(frame, VADUserStoppedSpeakingFrame):
                # Avoid a redundant commit when Moonshine already finalized the speech segment.
                await super(OpenAIRealtimeSTTService, self).process_frame(frame, direction)
                if self._turn_transcribed:
                    await self._clear_audio_buffer()
                    await self.push_frame(TranscriptionFinalizedFrame())
                else:
                    self._commit_pending = True
                    await self._commit_audio_buffer()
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
        # Silence threshold stays above local Silero VAD (0.2s) so local VAD commits first.
        await self._ws_send(
            {
                "type": "session.update",
                "session": {
                    "model": self._settings.model,
                    "turn_detection": {"silence_duration_ms": 800},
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

    async def _handle_transcription_completed(self, evt: dict):
        transcript = evt.get("transcript", "").strip()
        finalized = self._commit_pending
        self._commit_pending = False
        now = time.monotonic()
        if not transcript:
            return
        if transcript == self._last_transcript and (now - self._last_transcript_at) < 1.5:
            return
        self._turn_transcribed = True
        self._last_transcript = transcript
        self._last_transcript_at = now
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
        if finalized:
            await self._clear_audio_buffer()


class LemonadeLLMService(OpenAILLMService):
    """OpenAI-compatible LLM service tuned for Lemonade backends."""

    # FastFlowLM templates reject the OpenAI "developer" role with HTTP 500.
    supports_developer_role: bool = False

    def build_chat_completion_params(self, params_from_context: OpenAILLMInvocationParams) -> dict:
        params = super().build_chat_completion_params(params_from_context)
        # Keep reasoning disabled for low-latency spoken turns across FLM and GGUF models.
        self._merge_extra_body(params, {"reasoning_effort": "none"})
        return params


class LemonadeTTSService(TTSService):
    """Streaming OpenAI-compatible HTTP TTS service for Lemonade (Kokoro and others)."""

    Settings = TTSSettings
    _settings: Settings

    def __init__(
        self,
        *,
        base_url: str,
        model: str,
        voice: str,
        api_key: str = _LEMONADE_API_KEY,
        sample_rate: int = LEMONADE_TTS_SAMPLE_RATE,
        **kwargs,
    ):
        super().__init__(
            sample_rate=sample_rate,
            push_start_frame=True,
            push_stop_frames=True,
            settings=TTSSettings(model=model, voice=voice, language=None),
            text_transforms=[("*", sanitize_spoken_text)],
            **kwargs,
        )
        self._client = AsyncOpenAI(api_key=api_key, base_url=base_url)

    def can_generate_metrics(self) -> bool:
        return True

    async def run_tts(self, text: str, context_id: str) -> AsyncGenerator[Frame, None]:
        model = assert_given(self._settings.model)
        voice = assert_given(self._settings.voice)
        try:
            await self.start_ttfb_metrics()
            async with self._client.audio.speech.with_streaming_response.create(
                model=model,
                voice=voice,
                input=text,
                response_format="pcm",
                extra_body={"stream": True},
            ) as response:
                if response.status_code != 200:
                    body = await response.text()
                    logger.error(f"{self} TTS HTTP {response.status_code}: {body}")
                    yield ErrorFrame(error=f"TTS HTTP {response.status_code}: {body}")
                    return

                await self.start_tts_usage_metrics(text)
                carry = b""
                async for chunk in response.iter_bytes(self.chunk_size):
                    if not chunk:
                        continue
                    data = carry + chunk
                    if len(data) % 2:
                        carry = data[-1:]
                        data = data[:-1]
                    else:
                        carry = b""
                    if data:
                        await self.stop_ttfb_metrics()
                        yield TTSAudioRawFrame(data, self.sample_rate, 1, context_id=context_id)
        except APIError as exc:
            logger.error(f"{self} TTS error: {exc}")
            yield ErrorFrame(error=f"TTS error: {exc}")


def create_stt(settings: VoiceSettings) -> LemonadeRealtimeSTTService:
    return LemonadeRealtimeSTTService(
        api_key=_LEMONADE_API_KEY,
        base_url=lemonade_realtime_url(settings.lemonade_url),
        model=settings.stt_model,
        language=Language.EN,
    )


def create_llm(settings: VoiceSettings, system_instruction: str) -> LemonadeLLMService:
    return LemonadeLLMService(
        api_key=_LEMONADE_API_KEY,
        base_url=settings.lemonade_url,
        settings=LemonadeLLMService.Settings(
            model=settings.llm_model,
            system_instruction=system_instruction,
        ),
    )


def create_tts(settings: VoiceSettings) -> LemonadeTTSService:
    return LemonadeTTSService(
        api_key=_LEMONADE_API_KEY,
        base_url=settings.lemonade_url,
        model=settings.tts_model,
        voice=settings.tts_voice,
    )
