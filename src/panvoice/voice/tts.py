"""The agents' voices: Phonon in process, Kokoro over Lemonade when Phonon cannot start.

Each coding agent speaks with its own Phonon voice. The pick belongs to the daemon: the PWA sets it, voice.json
in the state directory keeps it, and every call reads it. PANVOICE_TTS_VOICE replaces PanCode's default voice
and PANVOICE_TTS_ENGINE=kokoro forces the fallback.
"""

from collections.abc import AsyncGenerator, AsyncIterator, Iterator
from contextlib import closing, suppress
from functools import cache
from typing import Any
import asyncio
import io
import json
import os
import re
import threading
import wave

import numpy as np
from loguru import logger
from openai import AsyncOpenAI

from pipecat.frames.frames import ErrorFrame, Frame, StartFrame, TTSAudioRawFrame
from pipecat.services.settings import TTSSettings
from pipecat.services.tts_service import TTSService
from pipecat.utils.text.transforms.voice_formatter import VoiceFormatter

from panvoice.agents import AGENTS
from panvoice.push import default_state_dir, write_private_file
from panvoice.voice.bridge import AGENT_NAMES, QUESTION_ACKS, TASK_ACKS, greeting
from panvoice.voice.services import LEMONADE_TTS_SAMPLE_RATE, _LEMONADE_API_KEY, lemonade_url

# The shipped Phonon voices as (gender, accent). The stack lane screened each at UTMOS 4.46 or higher and
# first audio under 50 ms.
VOICES = {
    "Russell": ("male", "American"),
    "Easton": ("male", "American"),
    "Micah": ("male", "American"),
    "Miles": ("male", "American"),
    "Toby": ("male", "British"),
    "Hadley": ("female", "American"),
    "Harper": ("female", "American"),
    "Delia": ("female", "American"),
    "Juniper": ("female", "American"),
    "Maeve": ("female", "British"),
}
AGENT_VOICES = {spec.id: spec.default_voice for spec in AGENTS}
_KOKORO_MODEL, _KOKORO_VOICE = "kokoro-v1", "af_heart"
_PHONON_THREADS = 2  # first audio 39 to 42 ms median against 33 to 37 ms on 4, for half the cores

_SILENCE_THRESHOLD = 200
_PRE_ROLL_BYTES = LEMONADE_TTS_SAMPLE_RATE * 2 * 40 // 1000  # 40 ms keeps soft onsets like "s" and "h"
_CACHE_MAX_CHARS = 40
# Phonon's take of a line follows its seed. Of seeds 0 to 15 this one has the best worst-case UTMOS (3.22) among
# those whose every fixed phrase, in all ten voices, whisper-v3-turbo heard right.
_PHRASE_SEED = 5
_CACHE_MAX_ENTRIES = 192
_PREWARM_PHRASES = (*QUESTION_ACKS, *TASK_ACKS, "Sent.", "Approved.", "Denied.", "Stopped.", *map(greeting, AGENT_NAMES.values()))
_PHRASE_CACHE: dict[tuple[str, str], bytes] = {}
_SAMPLE_LINE = "All four tests pass, and nothing is waiting on you."

_EXTENSIONS = {
    "py": "pie", "ts": "T S", "tsx": "T S X", "js": "J S", "jsx": "J S X", "json": "jason",
    "md": "markdown", "toml": "tommel", "yaml": "yammel", "yml": "yammel", "sh": "shell",
    "txt": "text", "lock": "lock", "rs": "R S", "go": "go", "css": "C S S", "html": "H T M L",
}
_EXT_GROUP = "|".join(_EXTENSIONS)
# Model control tokens and markdown decoration an agent's words can carry; a code fence is dropped whole.
_MARKUP_RE = re.compile(r"<\|[^|]*\|>|```.*?```|`([^`]*)`|\*\*([^*]+)\*\*|__([^_]+)__", re.DOTALL)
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
    """Drop markup, then rewrite code, numbers, units and abbreviations the way a person says them."""
    text = " ".join(_MARKUP_RE.sub(lambda m: next(filter(None, m.groups()), ""), text).split())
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


def _voice_path():
    return default_state_dir() / "voice.json"


def _picks() -> dict[str, str]:
    with suppress(OSError, ValueError, TypeError):
        stored = json.loads(_voice_path().read_text(encoding="utf-8"))
        if isinstance(stored, dict):
            return {agent: voice for agent, voice in stored.items() if agent in AGENT_VOICES and voice in VOICES}
    return {}


def agent_voices() -> dict[str, str]:
    """The voice each agent speaks with: the operator's picks over the defaults."""
    return {**AGENT_VOICES, "pancode": os.environ.get("PANVOICE_TTS_VOICE") or AGENT_VOICES["pancode"], **_picks()}


def set_agent_voice(agent: str, voice: str) -> None:
    if agent not in AGENT_VOICES or voice not in VOICES:
        raise ValueError(f"unknown agent {agent!r} or voice {voice!r}")
    write_private_file(_voice_path(), json.dumps({**_picks(), agent: voice}).encode("utf-8"))


def voice_choices() -> dict[str, Any]:
    """What the PWA's voice selector shows: the shipped voices and each agent's current one."""
    voices = [{"id": name, "label": name, "gender": gender, "accent": accent} for name, (gender, accent) in VOICES.items()]
    catalog = [{"id": spec.id, "name": spec.name} for spec in AGENTS]
    return {"voices": voices, "agents": agent_voices(), "catalog": catalog}


@cache
def _phonon():
    import ptts

    ptts.set_num_threads(_PHONON_THREADS)
    return ptts.TTS(ptts.DEFAULT_MODEL, lang="en", quant="q8")


# Phonon is not thread-safe; calls, voice loads and samples take turns on it.
_LOCK = threading.Lock()


def _stream(voice: str, text: str, stop: threading.Event) -> Iterator[bytes]:
    """Phonon's speech as int16 PCM chunks, ending at the next chunk once stop is set."""
    seed = _PHRASE_SEED if len(text) <= _CACHE_MAX_CHARS else None
    with _phonon().stream(text, voice=voice, seed=seed) as audio:  # leaving the block stops Phonon's workers
        for chunk in audio:
            if stop.is_set():
                return
            yield np.clip(chunk * 32767, -32768, 32767).astype(np.int16).tobytes()


def _say(voice: str, text: str) -> bytes:
    with _LOCK:
        return b"".join(_stream(voice, text, threading.Event()))


@cache
def _load(voice: str) -> None:
    for phrase in _PREWARM_PHRASES:
        _PHRASE_CACHE[voice, phrase] = trim_leading_silence(_say(voice, phrase), bytearray())[0]


def warm(voice: str) -> bool:
    """Load a Phonon voice and cache its fixed phrases; False when it cannot start."""
    try:
        _load(voice)
    except Exception as exc:
        logger.warning("Phonon voice {!r} failed to start ({}); speaking with Kokoro", voice, exc)
        return False
    return True


@cache
def sample(voice: str) -> bytes:
    """A short line in one of the shipped voices as a WAV file, for the selector's play button."""
    if voice not in VOICES:
        raise ValueError(f"unknown voice {voice!r}")
    out = io.BytesIO()
    with wave.open(out, "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(LEMONADE_TTS_SAMPLE_RATE)
        wav.writeframes(_say(voice, _SAMPLE_LINE))
    return out.getvalue()


class AgentTTSService(TTSService):
    """Streams an agent's speech from Phonon or Kokoro, with short fixed phrases cached."""

    def __init__(self, *, voice: str, phonon: bool, **kwargs):
        super().__init__(
            sample_rate=LEMONADE_TTS_SAMPLE_RATE,
            push_start_frame=True,
            push_stop_frames=True,
            settings=TTSSettings(model="phonon" if phonon else _KOKORO_MODEL, voice=voice, language=None),
            text_transforms=[("*", speakable)],
            **kwargs,
        )
        self._voice = voice
        self._phonon = phonon
        self._kokoro = AsyncOpenAI(api_key=_LEMONADE_API_KEY, base_url=lemonade_url())

    def can_generate_metrics(self) -> bool:
        return True

    def _use_kokoro(self) -> None:
        self._phonon, self._voice = False, _KOKORO_VOICE

    async def start(self, frame: StartFrame) -> None:
        await super().start(frame)
        if self._phonon and not await asyncio.to_thread(warm, self._voice):
            self._use_kokoro()

    async def _phonon_pcm(self, text: str) -> AsyncIterator[bytes]:
        voice = self._voice
        loop = asyncio.get_running_loop()
        queue: asyncio.Queue[bytes | Exception | None] = asyncio.Queue()
        stop = threading.Event()

        def produce() -> None:
            item: Exception | None = None
            try:
                # Closing the chunks under the lock ends an interrupted stream before the next line starts.
                with _LOCK, closing(_stream(voice, text, stop)) as chunks:
                    for chunk in chunks:
                        loop.call_soon_threadsafe(queue.put_nowait, chunk)
            except Exception as exc:
                item = exc
            loop.call_soon_threadsafe(queue.put_nowait, item)

        threading.Thread(target=produce, name="phonon-tts", daemon=True).start()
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

    async def _pcm(self, text: str) -> AsyncIterator[bytes]:
        if self._phonon:
            try:
                async for data in self._phonon_pcm(text):
                    yield data
                return
            except Exception as exc:
                # A line Phonon dropped is said again from its start, so the caller never gets half of it.
                logger.warning("Phonon failed on a line ({}); this call speaks with Kokoro from here", exc)
                self._use_kokoro()
        async for data in self._kokoro_pcm(text):
            yield data

    async def run_tts(self, text: str, context_id: str) -> AsyncGenerator[Frame, None]:
        voice = self._voice
        await self.start_ttfb_metrics()
        await self.start_tts_usage_metrics(text)
        if (cached := _PHRASE_CACHE.get((voice, text))) is not None:
            await self.stop_ttfb_metrics()
            step = max(2, self.chunk_size & ~1)
            for off in range(0, len(cached), step):
                yield TTSAudioRawFrame(cached[off : off + step], self.sample_rate, 1, context_id=context_id)
            return

        cacheable = len(text) <= _CACHE_MAX_CHARS and len(_PHRASE_CACHE) < _CACHE_MAX_ENTRIES
        captured = bytearray()
        pre_roll = bytearray()
        speaking = False
        try:
            async for data in self._pcm(text):
                if not speaking:
                    data, speaking = trim_leading_silence(data, pre_roll)
                    if not data:
                        continue
                if cacheable:
                    captured.extend(data)
                await self.stop_ttfb_metrics()
                yield TTSAudioRawFrame(data, self.sample_rate, 1, context_id=context_id)
        except Exception as exc:
            logger.error("{} TTS error: {}", self, exc)
            yield ErrorFrame(error=f"TTS error: {exc}")
            return
        if captured and voice == self._voice:  # a line that fell back to Kokoro midway is not one take
            _PHRASE_CACHE[voice, text] = bytes(captured)


def _phonon_enabled() -> bool:
    engine = os.environ.get("PANVOICE_TTS_ENGINE") or "phonon"
    if engine not in ("phonon", "kokoro"):
        logger.warning("Unknown PANVOICE_TTS_ENGINE {!r}; using phonon", engine)
    return engine != "kokoro"


def preload() -> None:
    """Load the agents' voices and fixed phrases before serving, then the other voices behind it.

    No call waits seconds for its voice, and a voice picked in the PWA is already loaded.
    """
    if not _phonon_enabled():
        return
    mine = set(agent_voices().values())
    for voice in mine:
        warm(voice)

    def rest() -> None:  # not a daemon thread: Phonon aborts the process when the interpreter exits under it
        for voice in VOICES:
            if voice not in mine and threading.main_thread().is_alive():
                warm(voice)

    threading.Thread(target=rest, name="voice-preload").start()


def create_tts(agent: str) -> AgentTTSService:
    """The voice of one call: the agent's own, or PanCode's for an agent without one."""
    voices = agent_voices()
    phonon = _phonon_enabled()
    voice = voices.get(agent, voices["pancode"]) if phonon else _KOKORO_VOICE
    logger.info("Call voice for {}: {}", agent, voice)
    return AgentTTSService(voice=voice, phonon=phonon)
