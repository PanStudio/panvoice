"""Speech to text: Moonshine in this process, or over Lemonade, plus env configuration."""

from collections.abc import Callable, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from functools import cache
import asyncio
import os
import re
from urllib.parse import quote, urlsplit, urlunsplit

import numpy as np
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
from pipecat.services.settings import STTSettings
from pipecat.services.stt_service import STTService
from pipecat.transcriptions.language import Language
from pipecat.utils.time import time_now_iso8601
from pipecat.utils.types import assert_given
from websockets.protocol import State

from panvoice.line import Target
from panvoice.voice.turns import file_name_fixer, fix_vocabulary, session_files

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
        self._session_files = file_name_fixer(await session_files(target))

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


# Words a speech model has no reason to expect; Moonshine leans toward them without retraining. Each call
# adds its session's Python file names and PANVOICE_STT_KEYTERMS adds more, comma separated. Keep the list
# short: a long or boosted list invents them.
_KEYTERMS = ("pytest", "git status", "git diff", "git log", "git commit", "npm install", "PanCode", "Panos")
_MAX_FILE_KEYTERMS = 12  # a session with more Python files than this biases toward none of them
_MOONSHINE_TAIL = [0.0] * (LEMONADE_STT_SAMPLE_RATE // 10)


def _keyterms(files: Sequence[str] = ()) -> list[str]:
    extra = [t.strip() for t in os.environ.get("PANVOICE_STT_KEYTERMS", "").split(",") if t.strip()]
    return list(dict.fromkeys([*_KEYTERMS, *extra, *(files if len(files) <= _MAX_FILE_KEYTERMS else ())]))


@cache
def _moonshine():
    """The shared in-process Moonshine model: loaded once, then one stream per VAD segment."""
    # Moonshine decodes on one core; its default thread pool only fights the rest of the machine
    # (330 ms per flush against 113 ms on a busy zbook).
    os.environ.setdefault("MOONSHINE_ORT_SINGLE_THREAD", "1")
    import moonshine_voice
    from moonshine_voice.transcriber import Transcriber

    arch = moonshine_voice.ModelArch[(os.environ.get("PANVOICE_STT_MODEL") or "medium").upper() + "_STREAMING"]
    transcriber = Transcriber(*moonshine_voice.get_model_for_language("en", arch))
    transcriber.set_keyterms(_keyterms())
    return transcriber


class MoonshineLocalSTTService(STTService):
    """Moonshine streaming in this process: it transcribes while the founder speaks and flushes at VAD stop.

    No socket and no second VAD sit between the call and the model, so the final transcript costs one
    decode pass instead of a 350 ms silence flush through Lemonade. A fresh stream per segment keeps a
    reused stream from inventing a leading "Yeah".
    """

    def __init__(self, *, target: Target | None = None, **kwargs):
        super().__init__(
            sample_rate=LEMONADE_STT_SAMPLE_RATE,
            # A safety net only: every VAD stop ends in a finalized transcript, which ends the turn first.
            ttfs_p99_latency=1.5,
            settings=STTSettings(model="moonshine-streaming", language=Language.EN),
            **kwargs,
        )
        # One worker keeps audio in order and the model off the event loop.
        self._worker = ThreadPoolExecutor(max_workers=1, thread_name_prefix="moonshine")
        self._stream = None
        self._speaking = False
        self._heard = 0.0  # seconds of audio given to the open stream
        self._speech_from = 0.0  # where in the open stream the founder's speech began
        self._target = target
        self._session_files: Callable[[str], str] = lambda text: text

    def _open(self) -> None:
        self._stream = _moonshine().create_stream(update_interval=0.2)
        self._stream.start()
        self._heard = 0.0

    def _add(self, audio: bytes) -> None:
        pcm = np.frombuffer(audio, dtype=np.int16).astype(np.float32) / 32768.0
        self._stream.add_audio(pcm.tolist(), LEMONADE_STT_SAMPLE_RATE)
        self._heard += pcm.size / LEMONADE_STT_SAMPLE_RATE

    def _flush(self) -> str:
        stream, speech_from = self._stream, self._speech_from
        # A pass that lands exactly on the last sample leaves the held-back tail undecoded; 100 ms of
        # silence makes the closing pass that stop() runs decode it.
        stream.add_audio(_MOONSHINE_TAIL, LEMONADE_STT_SAMPLE_RATE)
        lines = stream.stop().lines
        stream.close()
        self._open()
        # Lines that ended before this speech began are noise from between turns.
        return " ".join(t for line in lines if line.start_time + line.duration >= speech_from and (t := line.text.strip()))

    async def start(self, frame: StartFrame):
        await super().start(frame)
        await asyncio.get_running_loop().run_in_executor(self._worker, self._open)
        if self._target is not None:
            self.create_task(self._learn_session_files(self._target), "session-files")

    async def _learn_session_files(self, target: Target):
        files = await session_files(target)
        self._session_files = file_name_fixer(files)
        # Key terms may change while a stream runs; they apply from the next decode pass.
        self._worker.submit(_moonshine().set_keyterms, _keyterms(files))

    async def cleanup(self):
        self._worker.shutdown(wait=False, cancel_futures=True)
        await super().cleanup()

    async def run_stt(self, audio: bytes):
        # Never awaited: waiting on a decode pass would hold back the audio the VAD downstream needs.
        self._worker.submit(self._add, audio)
        yield None

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        if isinstance(frame, VADUserStartedSpeakingFrame):
            self._speaking = True
            # VAD confirms speech 0.2 s after it began; half a second more covers a soft first word.
            self._worker.submit(lambda: setattr(self, "_speech_from", self._heard - 0.7))
        elif isinstance(frame, VADUserStoppedSpeakingFrame):
            self._speaking = False
            self.create_task(self._finalize(), "moonshine-final")

    async def _finalize(self) -> None:
        raw = await asyncio.get_running_loop().run_in_executor(self._worker, self._flush)
        text = fix_vocabulary(self._session_files(raw))
        if not text:
            if not self._speaking:
                await self.push_frame(TranscriptionFinalizedFrame())
            return
        await self.emit_stt_usage_metrics()
        frame = TranscriptionFrame(text, self._user_id, time_now_iso8601())
        # Speech that resumed while this was decoding keeps the turn open: only the last segment is final.
        frame.finalized = not self._speaking
        await self.push_frame(frame)


STT_MODELS = {"moonshine": "Moonshine-Medium-Streaming", "whisper": "whisper-v3-turbo-FLM"}


def _engine() -> str:
    engine = os.environ.get("PANVOICE_STT_ENGINE") or "moonshine-local"
    if engine == "moonshine-local":
        try:
            _moonshine()
        except Exception as exc:
            logger.warning("Moonshine failed to load in process ({}); transcribing over Lemonade", exc)
            return "moonshine"
    elif engine not in STT_MODELS:
        logger.warning("Unknown PANVOICE_STT_ENGINE {!r}; using moonshine", engine)
        return "moonshine"
    return engine


def preload() -> None:
    """Load the in-process speech model now when it is the call's engine, so no call waits for it."""
    _engine()


def create_stt(settings: VoiceSettings, target: Target | None = None) -> STTService:
    engine = _engine()
    if engine == "moonshine-local":
        return MoonshineLocalSTTService(target=target)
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
