"""The call's router between a Pipecat pipeline and a Line. PanVoice is ears and mouth here and runs no model.

A finished user turn is a clear yes or no to an open voice-approvable approval, an option of an open
question, or words for the agent: talk where the manifest lists it, streamed clause by clause into TTS,
else say, an "On it." and the answer when it comes back. Line events speak cards, run outcomes and the
answers this call is owed.
"""

import asyncio
import difflib
import re
import time
from collections.abc import Coroutine, Sequence

from loguru import logger
from pipecat.frames.frames import (
    Frame,
    InterruptionFrame,
    LLMContextFrame,
    LLMContextUserTurnFrame,
    TTSSpeakFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor

from panvoice.line import (
    Answer,
    Approval,
    ApprovalClosed,
    ApprovalOpened,
    Closed,
    Line,
    LineError,
    Manifest,
    ManifestChanged,
    Page,
    Phase,
    Question,
    QuestionClosed,
    QuestionOpened,
    RunEvent,
    Said,
    Talk,
    voice_approvable,
)

# A verdict is a head word followed only by a few filler words: "yeah do it please", "no leave it".
# Any other word, such as a second verb or a question, sends the utterance to the agent instead.
_HEADS = {
    True: frozenset("yes yeah yep yup sure ok okay approve approved allow go do confirm confirmed sounds".split()),
    False: frozenset("no nope nah not deny denied reject decline don't".split()),
}
_FILLER = {
    True: frozenset("go ahead and do it please sure thanks thank you now then that just yes yeah ok okay approve allow sounds good right sir correct".split()),
    False: frozenset("no nope not don't do it that leave alone thanks thank you please just deny for now".split()),
}
_STOP = frozenset({"stop", "cancel", "hold on", "wait stop", "never mind", "stop that", "stop it", "stop please", "please stop"})
_ORDINALS = ("first|one|1", "second|two|2", "third|three|3", "fourth|four|4")
_FILLER_RE = re.compile(r"^(?:(?:let's|let us|i'll|i will|i|we)\s+)?(?:go with|pick|choose|select|take|use|the|option|number)\s+|\s+(?:please|one|option)$")
_FENCE_RE = re.compile(r"```.*?(?:```|\Z)", re.DOTALL)
_MARKUP_RE = re.compile(r"[`*]+|^\s*(?:#+|>|[-+*]|\d+\.)\s+")
_CODEISH_RE = re.compile(r"\S*[/\\]\S*|\S+\.(?:py|ts|tsx|js|jsx|json|md|toml|ya?ml|sh|rs|go|txt|html|css|ipynb)\b|(?<!\S)--?\w[\w-]*")
_SHELL_RE = re.compile(r"[|;&<>$=`{}\[\]]")
_SENTENCE_RE = re.compile(r".+?[.!?](?=\s|$)")
_ACK = "On it."
_TAP = "That one needs a tap on your screen. Please tap Approve or Deny."
_DONE = ("idle", "ended")


def _norm(text: str) -> str:
    return " ".join(re.sub(r"[^\w\s']+", " ", text.casefold()).split())


def yes_or_no(text: str) -> bool | None:
    """True for a clear yes, False for a clear no, None for anything else."""
    words = re.sub(r"\bdo not\b", "don't", _norm(text)).split()
    if not words or len(words) > 6 or text.rstrip().endswith("?"):
        return None
    for verdict in (True, False):
        if words[0] in _HEADS[verdict] and all(w in _FILLER[verdict] for w in words[1:]):
            return verdict
    return None


def match_option(text: str, question: Question) -> str | None:
    """The one option label an utterance names, by exact label, ordinal or a close STT slip, else None."""
    norm = _norm(text)
    while (core := _FILLER_RE.sub("", norm)) != norm:
        norm = core
    labels = {_norm(o.label): o.label for o in question.options}
    if norm in labels:
        return labels[norm]
    for idx, words in enumerate(_ORDINALS[: len(question.options)]):
        if norm in words.split("|"):
            return question.options[idx].label
    named = [label for key, label in labels.items() if re.search(rf"\b{re.escape(key)}\b", norm)]
    if len(named) == 1:
        return named[0]
    candidates = [norm, *(w for w in norm.split() if len(w) >= 3)]
    scored = sorted(((max(difflib.SequenceMatcher(None, c, key).ratio() for c in candidates), label) for key, label in labels.items()), reverse=True)
    if scored and scored[0][0] >= 0.78 and (len(scored) == 1 or scored[0][0] - scored[1][0] >= 0.08):
        return scored[0][1]
    return None


def spoken_gist(text: str) -> str:
    """The first prose sentence of screen-register text, with code, paths and markdown taken out."""
    for line in _FENCE_RE.sub("\n", text).splitlines():
        if line.startswith(("diff ", "index ", "@@", "+++", "---")):
            continue
        prose = " ".join(_CODEISH_RE.sub(" ", _MARKUP_RE.sub("", line)).split()).strip(" ,;:")
        if len(re.findall(r"[A-Za-z]{2,}", prose)) >= 2:
            return m.group(0) if (m := _SENTENCE_RE.match(prose)) else f"{prose}."
    return "Done. The details are on your screen."


def format_approval_speech(approval: Approval) -> str:
    # A command line, a path or the bare tool name stays on the screen; the tool and its class say enough aloud.
    reason = approval.reason.strip().rstrip(".")
    lines = (f"{reason[:1].upper()}{reason[1:]}.", *approval.consequence)
    spoken = [s for s in lines if len(s) > 1 and s[:-1] != approval.tool and not (_SHELL_RE.search(s) or _CODEISH_RE.search(s))]
    ask = "Say yes to approve or no to deny." if voice_approvable(approval) else "Please tap Approve or Deny on your screen."
    return " ".join([f"Approval needed for {approval.tool}, {approval.action_class.replace('_', ' ')}.", *spoken, ask])


def format_question_speech(questions: tuple[Question, ...]) -> str:
    parts: list[str] = []
    for q in questions:
        if text := q.question.strip():
            parts.append(text if text[-1] in ".?!" else f"{text}.")
        if q.options:
            parts.append(f"Options: {', '.join(opt.label for opt in q.options)}.")
    return " ".join(parts) or "Panos has a question for you."


class LineBridge(FrameProcessor):
    """Takes finished user turns from the user aggregator and speaks through the TTS after it."""

    def __init__(self, line: Line, manifest: Manifest, pages: Sequence[tuple[str, str]] = ()) -> None:
        super().__init__()
        self._opening = pages  # (pageId, text) the hub delivered and this call speaks before anything else
        self._pages = {page_id for page_id, _ in pages}
        self._line = line
        self._manifest = manifest
        self._approvals: dict[str, Approval] = {}
        self._questions: dict[str, tuple[Question, ...]] = {}
        self._phase = ""
        self._talk: Talk | None = None
        self._owed = False  # a say or steered talk whose answer this call speaks when it arrives
        self._answered = False  # that answer was spoken
        self._screen = ""  # the owed turn's latest screen text, spoken as a gist when no response was
        self._user_speaking = False
        self._held: list[str] = []  # event speech that waits for the user to finish
        self._tasks: set[asyncio.Task[None]] = set()

    def start(self) -> None:
        """Start speaking line events; call once the phone is connected."""
        self._spawn(self._consume_events())

    async def cleanup(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await super().cleanup()

    def _spawn(self, coro: Coroutine[None, None, None]) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _speak(self, text: str) -> None:
        if text.strip():
            await self.push_frame(TTSSpeakFrame(text=text))

    async def _announce(self, text: str) -> None:
        if self._user_speaking:
            self._held.append(text)
        else:
            await self._speak(text)

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)
        if isinstance(frame, (LLMContextUserTurnFrame, LLMContextFrame)):
            if isinstance(frame, LLMContextUserTurnFrame) and not frame.speculation and frame.text.strip():
                self._spawn(self._route(frame.text.strip()))
            return
        if isinstance(frame, InterruptionFrame) and self._talk is not None:
            await self._talk.cancel()
        elif isinstance(frame, UserStartedSpeakingFrame):
            self._user_speaking = True
        elif isinstance(frame, UserStoppedSpeakingFrame):
            self._user_speaking = False
            held, self._held = self._held, []
            for text in held:
                await self._speak(text)
        await self.push_frame(frame, direction)

    def _owe_answer(self) -> None:
        self._owed, self._answered, self._screen = True, False, ""

    async def _route(self, text: str) -> None:
        cmds = self._manifest.commands
        logger.debug("Routing user turn: {!r}", text)
        try:
            # Stop words interrupt a run; while the session is idle there is nothing to stop, so they are just words.
            if "interrupt" in cmds and self._phase not in ("", *_DONE) and _norm(text) in _STOP:
                await self._line.interrupt()
                self._owed = False
                return await self._speak("Stopped.")
            if self._approvals:
                approval = next(reversed(self._approvals.values()))
                by_voice = "decide" in cmds and voice_approvable(approval)
                if (allow := yes_or_no(text)) is not None:
                    if not by_voice:
                        return await self._speak(_TAP)
                    await self._line.decide(approval.request_id, allow)
                    self._approvals.pop(approval.request_id, None)
                    return await self._speak("Approved." if allow else "Denied.")
                # Without talk nothing could discuss the card, and a say would only queue behind it.
                if by_voice and "talk" not in cmds:
                    return await self._speak("Say yes or no to the open approval, or tap it on your screen.")
            if self._questions:
                request_id, questions = next(reversed(self._questions.items()))
                q = questions[0]
                label = match_option(text, q) if len(questions) == 1 else None
                # Free text answers a question unless talk is there to discuss a question that has options.
                if "reply" in cmds and (label or (len(questions) == 1 and q.allow_free_text and not (q.options and "talk" in cmds))):
                    await self._line.reply(request_id, (Answer(options=(label,)) if label else Answer(text=text),))
                    self._questions.pop(request_id, None)
                    return await self._speak("Sent.")
                if "talk" not in cmds:
                    return await self._speak("Please answer the open question on your screen.")
            if "talk" in cmds:
                self._talk = talk = await self._line.talk(text, "voice")
                self._spawn(self._settle(talk))
                async for clause in talk:
                    await self._speak(clause)
            elif "say" in cmds:
                await self._line.say(text)
                self._owe_answer()
                await self._speak(_ACK)
            else:
                await self._speak("This call can only listen.")
        except LineError as exc:
            await self._speak(str(exc))
        except Exception:
            logger.exception("Routing a user turn failed")

    async def _settle(self, talk: Talk) -> None:
        """Owe the answer of a steered talk, even one the user cut off."""
        try:
            if (await talk.done).action == "steered":
                self._owe_answer()
        except LineError:
            pass  # _route speaks it
        finally:
            if self._talk is talk:
                self._talk = None

    async def _consume_events(self) -> None:
        for _, text in self._opening:
            await self._speak(text)
        try:
            async for event in self._line.events():
                match event:
                    case Phase(phase=phase):
                        self._phase = phase
                        if phase in _DONE and self._owed and (self._answered or self._screen):
                            self._owed = False
                            if not self._answered:
                                await self._announce(spoken_gist(self._screen))
                    case Said(text=text, kind="response") if self._owed:
                        self._answered = True
                        self._owed = self._phase not in _DONE
                        await self._announce(text)
                    case Said(text=text, kind="screen") if self._owed:
                        self._screen = text
                    case ApprovalOpened(approval=a) if a.request_id not in self._approvals:
                        self._approvals[a.request_id] = a
                        await self._announce(format_approval_speech(a))
                    case ApprovalClosed(request_id=request_id):
                        self._approvals.pop(request_id, None)
                    case QuestionOpened(request_id=request_id, questions=questions) if request_id not in self._questions:
                        self._questions[request_id] = questions
                        await self._announce(format_question_speech(questions))
                    case QuestionClosed(request_id=request_id):
                        self._questions.pop(request_id, None)
                    # A completion is news unless the answer this call is owed will cover it; a failure always is.
                    case RunEvent(kind="run.completed" | "run.failed" as kind) if kind == "run.failed" or not self._owed:
                        await self._announce(event.summary())
                    case Page(page_id=page_id, text=text) if page_id not in self._pages and event.expires_at > time.time():
                        self._pages.add(page_id)
                        await self._announce(text)
                    case ManifestChanged(manifest=manifest):
                        self._manifest = manifest
                    case Closed():
                        await self._announce("The session has closed.")
        except Exception:
            logger.exception("Line event consumer failed")
