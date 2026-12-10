"""Panos's voice: Pocket TTS or Phonon in process, Kokoro over Lemonade when neither can start.

PANVOICE_TTS_ENGINE picks the engine (pocket, phonon or kokoro) and PANVOICE_TTS_VOICE its voice.
"""

from collections.abc import AsyncGenerator, AsyncIterator, Callable, Iterator
from contextlib import closing
from functools import cache
import asyncio
import os
import re
import threading
import warnings

import numpy as np
from loguru import logger
from openai import AsyncOpenAI

from pipecat.frames.frames import ErrorFrame, Frame, StartFrame, TTSAudioRawFrame
from pipecat.services.settings import TTSSettings
from pipecat.services.tts_service import TTSService
from pipecat.utils.text.transforms.voice_formatter import VoiceFormatter

from panvoice.voice.services import (
    LEMONADE_TTS_SAMPLE_RATE,
    VoiceSettings,
    _LEMONADE_API_KEY,
    sanitize_spoken_text,
)

# Measured winners (UTMOS, round-trip WER, first audio): Pocket int8 "jane", Phonon q8 "Hadley", Kokoro "af_heart".
DEFAULT_VOICES = {"pocket": "jane", "phonon": "Hadley", "kokoro": "af_heart"}
_KOKORO_MODEL = "kokoro-v1"
_POCKET_THREADS = 4
_PHONON_THREADS = 2  # first audio 39 to 42 ms median against 33 to 37 ms on 4, for half the cores

_SILENCE_THRESHOLD = 200
_PRE_ROLL_BYTES = LEMONADE_TTS_SAMPLE_RATE * 2 * 40 // 1000  # 40 ms keeps soft onsets like "s" and "h"
_CACHE_MAX_CHARS = 32
# Phonon's take of a line follows its seed. Seed 10 gave the cached acks their best worst-case take (stack lane, UTMOS).
_PHRASE_SEED = 10
_CACHE_MAX_ENTRIES = 32
_PREWARM_PHRASES = ("On it.", "Sent.", "Approved.", "Denied.", "Stopped.", "Panos here. What do you need?")
_PHRASE_CACHE: dict[tuple[str, str, str], bytes] = {}

_EXTENSIONS = {
    "py": "pie", "ts": "T S", "tsx": "T S X", "js": "J S", "jsx": "J S X", "json": "jason",
    "md": "markdown", "toml": "tommel", "yaml": "yammel", "yml": "yammel", "sh": "shell",
    "txt": "text", "lock": "lock", "rs": "R S", "go": "go", "css": "C S S", "html": "H T M L",
}
_EXT_GROUP = "|".join(_EXTENSIONS)
_CODE_SPEECH = (
    (re.compile(r"\bREADME\b"), "read me"),
    (re.compile(r"\bOK\b"), "okay"),
    (re.compile(r"\bpytest\b", re.I), "pie test"),
    (re.compile(r"\be\.g\.", re.I), "for example"),
    (re.compile(r"\bi\.e\.", re.I), "that is"),
    (re.compile(r"\betc\.", re.I), "et cetera"),
    (re.compile(r"\bvs\.?(?=\s)", re.I), "versus"),
    # A path to a file is spoken as its file name; other slashes are read out.
    (re.compile(rf"\b(?:[\w.-]+/)+([\w-]+\.(?:{_EXT_GROUP}))\b"), r"\1"),
    (re.compile(r"(?<=\w)/(?=\w)"), " slash "),
    (re.compile(rf"\b([\w-]+)\.({_EXT_GROUP})\b"), lambda m: f"{m[1]} dot {_EXTENSIONS[m[2]]}"),
    (re.compile(r"(?<=[A-Za-z0-9])_(?=[A-Za-z0-9])"), " "),
    (re.compile(r"(?<=[a-z])(?=[A-Z][a-z])"), " "),
    (re.compile(r"\b(?=[0-9a-f]*\d)(?=[0-9a-f]*[a-f])([0-9a-f]{4})[0-9a-f]{3,36}\b"), lambda m: " ".join(m[1])),
    (re.compile(r"\b(\d+)\.(\d+)\.(\d+)\b"), r"\1 point \2 point \3"),
    (re.compile(r"#(\d+)"), r"number \1"),
    (re.compile(r"(\d)\s?ms\b"), r"\1 milliseconds"),
)
_FORMATTER = VoiceFormatter(expand_numbers=True, number_digit_cutoff=2100)


async def speakable(text: str, text_type: str = "*") -> str:
    """Rewrite code, numbers, units and abbreviations the way a person says them."""
    for pattern, repl in _CODE_SPEECH:
        text = pattern.sub(repl, text)
    return await _FORMATTER(text, text_type)


def trim_leading_silence(data: bytes, pre_roll: bytearray) -> tuple[bytes, bool]:
    """Strip leading near-silent int16 PCM, keeping a short pre-roll so the onset is not clipped."""
    pcm = np.frombuffer(data, dtype=np.int16)
    loud = np.flatnonzero(np.abs(pcm.astype(np.int32)) >= _SILENCE_THRESHOLD)
    if loud.size == 0:
        pre_roll.extend(data)
        del pre_roll[:-_PRE_ROLL_BYTES]
        return b"", False
    start = int(loud[0]) * 2
    if start >= _PRE_ROLL_BYTES:
        out = data[start - _PRE_ROLL_BYTES :]
    else:
        out = bytes(pre_roll[start - _PRE_ROLL_BYTES :]) + data
    pre_roll.clear()
    return out, True


# Synthesizes text as float chunks, stopping at the next chunk once the event is set.
Synth = Callable[[str, threading.Event], Iterator[np.ndarray]]


@cache
def _pocket_model():
    import torch
    from pocket_tts import TTSModel

    warnings.filterwarnings("ignore", message="torch.quantize_per_tensor")
    torch.set_num_threads(_POCKET_THREADS)
    return TTSModel.load_model(quantize=True)


def _pocket_voice(voice: str) -> Synth:
    model = _pocket_model()
    state = model.get_state_for_audio_prompt(voice)
    return lambda text, stop: (chunk.numpy() for chunk in model.generate_audio_stream(state, text, stop=stop))


@cache
def _phonon_model():
    import ptts

    ptts.set_num_threads(_PHONON_THREADS)
    return ptts.TTS(ptts.DEFAULT_MODEL, lang="en", quant="q8")


def _phonon_voice(voice: str) -> Synth:
    model = _phonon_model()

    def synth(text: str, stop: threading.Event) -> Iterator[np.ndarray]:
        seed = _PHRASE_SEED if len(text) <= _CACHE_MAX_CHARS else None
        with model.stream(text, voice=voice, seed=seed) as audio:  # leaving the block stops Phonon's workers
            for chunk in audio:
                if stop.is_set():
                    return
                yield chunk

    return synth


_SYNTHS: dict[str, Callable[[str], Synth]] = {"pocket": _pocket_voice, "phonon": _phonon_voice}
# An in-process model is not thread-safe; calls, warmups and voice loads take turns on it.
_LOCK = threading.Lock()


def _pcm(chunk: np.ndarray) -> bytes:
    return np.clip(chunk * 32767, -32768, 32767).astype(np.int16).tobytes()


@cache
def _synth(engine: str, voice: str) -> Synth:
    """An in-process engine speaking with the voice, warmed with one short phrase."""
    with _LOCK:
        synth = _SYNTHS[engine](voice)
        for _ in synth("Hi.", threading.Event()):
            pass
    return synth


def warm(engine: str, voice: str) -> bool:
    """Load an in-process voice and cache its fixed phrases; False when it cannot start."""
    if engine not in _SYNTHS:
        return True
    try:
        synth = _synth(engine, voice)
        for phrase in _PREWARM_PHRASES:
            if (engine, voice, phrase) not in _PHRASE_CACHE:
                with _LOCK:
                    pcm = b"".join(map(_pcm, synth(phrase, threading.Event())))
                _PHRASE_CACHE[engine, voice, phrase] = trim_leading_silence(pcm, bytearray())[0]
    except Exception as exc:
        logger.warning("{} TTS voice {!r} failed to start ({}); speaking with Kokoro", engine, voice, exc)
        return False
    return True


class PanosTTSService(TTSService):
    """Streams Panos's speech from Pocket TTS or Kokoro, with short fixed phrases cached."""

    def __init__(self, *, engine: str, voice: str, lemonade_url: str, **kwargs):
        super().__init__(
            sample_rate=LEMONADE_TTS_SAMPLE_RATE,
            push_start_frame=True,
            push_stop_frames=True,
            settings=TTSSettings(model=engine, voice=voice, language=None),
            text_transforms=[("*", sanitize_spoken_text), ("*", speakable)],
            **kwargs,
        )
        self._engine = engine
        self._voice = voice
        self._kokoro = AsyncOpenAI(api_key=_LEMONADE_API_KEY, base_url=lemonade_url)

    def can_generate_metrics(self) -> bool:
        return True

    async def start(self, frame: StartFrame) -> None:
        await super().start(frame)
        if not await asyncio.to_thread(warm, self._engine, self._voice):
            self._engine, self._voice = "kokoro", DEFAULT_VOICES["kokoro"]

    async def _local_pcm(self, text: str) -> AsyncIterator[bytes]:
        synth = _synth(self._engine, self._voice)
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[bytes | Exception | None] = asyncio.Queue()
        stop = threading.Event()

        def produce() -> None:
            item: Exception | None = None
            try:
                # Closing the chunks under the lock ends an interrupted stream before the next line starts.
                with _LOCK, closing(synth(text, stop)) as chunks:
                    for chunk in chunks:
                        loop.call_soon_threadsafe(queue.put_nowait, _pcm(chunk))
            except Exception as exc:
                item = exc
            loop.call_soon_threadsafe(queue.put_nowait, item)

        threading.Thread(target=produce, name=f"{self._engine}-tts", daemon=True).start()
        try:
            while (item := await queue.get()) is not None:
                if isinstance(item, Exception):
                    raise item
                yield item
        finally:
            stop.set()  # an interruption closes this generator; the model stops at its next chunk

    async def _kokoro_pcm(self, text: str) -> AsyncIterator[bytes]:
        async with self._kokoro.audio.speech.with_streaming_response.create(
            model=_KOKORO_MODEL,
            voice=self._voice,
            input=text,
            response_format="pcm",
            extra_body={"stream": True},
        ) as response:
            if response.status_code != 200:
                raise RuntimeError(f"Kokoro HTTP {response.status_code}: {await response.text()}")
            carry = b""
            async for chunk in response.iter_bytes(self.chunk_size):
                data = carry + chunk
                cut = len(data) & ~1
                carry = data[cut:]
                if cut:
                    yield data[:cut]

    async def run_tts(self, text: str, context_id: str) -> AsyncGenerator[Frame, None]:
        key = (self._engine, self._voice, text)
        await self.start_ttfb_metrics()
        await self.start_tts_usage_metrics(text)
        if (cached := _PHRASE_CACHE.get(key)) is not None:
            await self.stop_ttfb_metrics()
            step = max(2, self.chunk_size & ~1)
            for off in range(0, len(cached), step):
                yield TTSAudioRawFrame(cached[off : off + step], self.sample_rate, 1, context_id=context_id)
            return

        cacheable = len(text) <= _CACHE_MAX_CHARS and len(_PHRASE_CACHE) < _CACHE_MAX_ENTRIES
        captured = bytearray()
        pre_roll = bytearray()
        speaking = False
        pcm = self._local_pcm(text) if self._engine in _SYNTHS else self._kokoro_pcm(text)
        try:
            async for data in pcm:
                if not speaking:
                    data, speaking = trim_leading_silence(data, pre_roll)
                    if not data:
                        continue
                if cacheable:
                    captured.extend(data)
                await self.stop_ttfb_metrics()
                yield TTSAudioRawFrame(data, self.sample_rate, 1, context_id=context_id)
        except Exception as exc:
            logger.error("{} {} TTS error: {}", self, self._engine, exc)
            yield ErrorFrame(error=f"TTS error: {exc}")
            return
        if captured:
            _PHRASE_CACHE[key] = bytes(captured)


def _choice() -> tuple[str, str]:
    engine = os.environ.get("PANVOICE_TTS_ENGINE") or "pocket"
    if engine not in DEFAULT_VOICES:
        logger.warning("Unknown PANVOICE_TTS_ENGINE {!r}; using pocket", engine)
        engine = "pocket"
    return engine, os.environ.get("PANVOICE_TTS_VOICE") or DEFAULT_VOICES[engine]


def preload() -> None:
    """Load the call voice and its fixed phrases now, so no call waits seconds for them."""
    warm(*_choice())


def create_tts(settings: VoiceSettings) -> PanosTTSService:
    engine, voice = _choice()
    return PanosTTSService(engine=engine, voice=voice, lemonade_url=settings.lemonade_url)
