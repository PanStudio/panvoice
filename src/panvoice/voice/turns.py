"""When the founder's turn ends: Smart Turn acoustics, a transcript that must not end mid-thought,
and spoken code vocabulary put back into written form."""

from collections.abc import Callable
from pathlib import Path
import asyncio
import os
import re
import time

from pipecat.audio.turn.smart_turn.base_smart_turn import SmartTurnParams
from pipecat.audio.turn.smart_turn.local_smart_turn_v3 import LocalSmartTurnAnalyzerV3
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADAnalyzer, VADParams, VADState
from pipecat.frames.frames import VADUserStoppedSpeakingFrame
from pipecat.processors.aggregators.llm_response_universal import LLMUserAggregatorParams
from pipecat.turns.empty_user_turn import EmptyUserTurnConfig
from pipecat.turns.user_stop import TurnAnalyzerUserTurnStopStrategy
from pipecat.turns.user_turn_strategies import UserTurnStrategies

from panvoice import acp
from panvoice.line import LineError, Target
from panvoice.pancode import list_sessions

# A transcript whose last word is one of these promises more words: the speaker is mid-thought.
_MID_THOUGHT = frozenset(
    "the them a an my our your their his her its some any every "
    "and or but because if than "
    "to of in on at for with from about into onto by "
    "is are was were can could would should will "
    "still just also "
    "um uh er erm hmm".split()
)
# A short reply that ends a sentence or signs off is finished, though Smart Turn, with so little audio to judge,
# often hears it as unfinished and waits out its whole stop window ("Bye.", "I am.", "okay thank you").
_SHORT_REPLY_WORDS = 4
_SIGN_OFFS = frozenset("thanks bye goodbye okay ok yes yeah yep no nope sure".split())
# "can you check", "please run": a command verb right after a lead-in still owes its object.
_BEFORE_END = frozenset("the an to at".split())  # "the end" is a whole thought; "calc.py end" is not
_LEAD_INS = frozenset("you please to and then just let's lets".split())
_COMMAND_VERBS = frozenset(
    "check run open show tell read fix add find make look try use update change remove delete write explain "
    "test build install commit push pull switch".split()
)

_VOCABULARY = (
    (re.compile(r"\b(?:get|kit|git)[\s-]+(status|diff|log|commit|push|pull|branch|checkout|stash|add|fetch|rebase|merge)\b", re.I), r"git \1"),
    (re.compile(r"\b(?:pi|pie|py)[\s-]?(?:test|tist|dist)\b|\bpytist\b|\bpiedist\b|\bpidist\b", re.I), "pytest"),
    (re.compile(r"\s+underscore\s+", re.I), "_"),
    (re.compile(r"\b(\w+)(?:\s*\.\s*|\s+dot\s+)(?:python|py|pi|pie|pipe)\b|\b(\w+)\s+(?:py|pipe)\b", re.I), r"\1\2.py"),
    (re.compile(r"\b(\w+)\s+dot\s+(js|ts|tsx|json|md|toml|yaml|sh|txt)\b", re.I), r"\1.\2"),
)


def _file_key(name: str) -> str:
    return re.sub(r"[\s_-]+", "_", name.lower())


async def session_files(target: Target) -> list[str]:
    """Names of the .py files at the top of the session's local working directory or one level down, inside it.

    The directory is listed, never read; a remote or unknown session has none.
    """
    try:
        if target.host is not None:
            return []
        if target.agent == "pancode":
            listed = await list_sessions(pancode=os.environ.get("PANVOICE_PANCODE") or "pancode")
        else:
            listed = acp.list_active_sessions()
        cwd = next((s.get("cwd") for s in listed if target.session_id in (s.get("id"), s.get("session_id"))), None)
        if not cwd:
            return []
        root = Path(cwd).resolve()
        return sorted({p.name for p in (*root.glob("*.py"), *root.glob("*/*.py")) if p.resolve().is_relative_to(root)})
    except (LineError, OSError, ValueError):
        return []


def file_name_fixer(files: list[str]) -> Callable[[str], str]:
    """Rewrite the session's own Python files spoken as words ("test calc pi") as their names (test_calc.py).

    Only these names count, so "the value of pi" stays.
    """
    if not files:
        return lambda text: text
    stems = {_file_key(f.removesuffix(".py")): f.removesuffix(".py") for f in files}
    spoken = "|".join(r"[\s_-]+".join(map(re.escape, re.split(r"[_-]+", stem))) for stem in sorted(stems.values(), key=len, reverse=True))
    pattern = re.compile(rf"\b({spoken})(?:\s*\.\s*|\s+dot\s+|\s+)(?:python|py|pi|pie|pipe)\b", re.I)
    return lambda text: pattern.sub(lambda m: f"{stems[_file_key(m[1])]}.py", text)


def ends_mid_thought(text: str) -> bool:
    words = re.findall(r"[a-z']+", text.lower())
    if not words:
        return False
    if len(words) > 1 and words[-1] == "end" and words[-2] not in _BEFORE_END:
        return True  # recognizers write a trailing "and" as "end"
    return words[-1] in _MID_THOUGHT or (len(words) > 1 and words[-1] in _COMMAND_VERBS and words[-2] in _LEAD_INS)


def ends_short_reply(text: str) -> bool:
    words = re.findall(r"[a-z']+", text.lower())
    if not words or len(words) > _SHORT_REPLY_WORDS or ends_mid_thought(text):
        return False
    return text.rstrip().endswith((".", "!", "?")) or words[-1] in _SIGN_OFFS or words[-2:] == ["thank", "you"]


def fix_vocabulary(text: str) -> str:
    """Rewrite code words speech recognizers spell out ("calc pi", "get status") as written."""
    for pattern, repl in _VOCABULARY:
        text = pattern.sub(repl, text)
    return text


class MidThoughtHoldStopStrategy(TurnAnalyzerUserTurnStopStrategy):
    """Smart Turn end-of-turn that waits out a transcript ending mid-thought and closes empty turns.

    Smart Turn judges the audio. When it calls the turn complete but the transcript ends on a word
    that promises more ("on the", "and", "um"), the stop waits until hold_secs after the speaker
    went quiet; speaking again inside that window keeps the turn open. Any other stop comes no sooner
    than min_quiet_secs after the speaker went quiet, so a pause between two clauses that a fast
    recognizer would otherwise beat does not end the turn. A turn whose speech the
    recognizer finalized as empty, or never transcribed before the STT safety net, ends then
    instead of stalling for the 5 s turn timeout. A stop that falls while the VAD already hears
    speech it has not yet confirmed waits for it: confirmed speech keeps the turn open, a false start
    ends it. After a finished sentence the VAD is quiet, so this costs nothing.
    """

    def __init__(self, *, vad: VADAnalyzer, hold_secs: float = 1.5, min_quiet_secs: float = 0.4, **kwargs):
        super().__init__(**kwargs)
        self._vad = vad
        self._hold_secs = hold_secs
        self._min_quiet_secs = min_quiet_secs
        self._quiet_since = 0.0
        self._hold_task: asyncio.Task | None = None

    @property
    def decision_scheduled(self) -> bool:
        return self._hold_task is not None

    async def _discard_pending_end_of_turn(self):
        await super()._discard_pending_end_of_turn()
        if self._hold_task is not None:
            await self.task_manager.cancel_task(self._hold_task)
            self._hold_task = None

    async def _handle_vad_user_stopped_speaking(self, frame: VADUserStoppedSpeakingFrame):
        self._quiet_since = time.monotonic() - frame.stop_secs
        await super()._handle_vad_user_stopped_speaking(frame)

    async def _handle_transcription_finalized(self):
        if not self._turn_complete and self._vad_stopped and not self._vad_user_speaking and ends_short_reply(self._text):
            self._turn_complete = True
        await super()._handle_transcription_finalized()

    async def _maybe_report_user_turn_stopped(self):
        if self._turn_complete and not self._text and (self._transcript_finalized or self._timeout_expired):
            await self.report_user_turn_stopped()
        else:
            await super()._maybe_report_user_turn_stopped()

    def _voice_rising(self) -> bool:
        # Pipecat exposes no public VAD state; STARTING is speech heard but not yet confirmed.
        return self._vad._vad_state in (VADState.STARTING, VADState.SPEAKING)

    async def report_user_turn_stopped(self, **kwargs):
        if self._hold_task is not None:
            return
        hold = self._hold_secs if ends_mid_thought(self._text) else self._min_quiet_secs
        wait = self._quiet_since + hold - time.monotonic()
        if wait > 0 or self._voice_rising():
            self._hold_task = self.task_manager.create_task(self._release(wait, kwargs), f"{self}::hold")
            return
        await super().report_user_turn_stopped(**kwargs)

    async def _release(self, wait: float, kwargs: dict):
        # Speech the VAD confirms meanwhile cancels this task through _discard_pending_end_of_turn.
        await asyncio.sleep(wait)
        while self._voice_rising():
            await asyncio.sleep(0.02)
        self._hold_task = None
        await super().report_user_turn_stopped(**kwargs)


def user_turn_params() -> LLMUserAggregatorParams:
    """VAD, end-of-turn and empty-turn settings for the caller's side of a call."""
    vad = SileroVADAnalyzer(params=VADParams(stop_secs=0.2))
    return LLMUserAggregatorParams(
        vad_analyzer=vad,
        user_turn_strategies=UserTurnStrategies(
            stop=[
                MidThoughtHoldStopStrategy(
                    vad=vad,
                    turn_analyzer=LocalSmartTurnAnalyzerV3(cpu_count=2, params=SmartTurnParams(stop_secs=1.5)),
                )
            ]
        ),
        # Speech nobody recognized ends quietly; Panos never asks the founder to repeat himself.
        empty_user_turn=EmptyUserTurnConfig(interrupted_prompt=None),
    )
