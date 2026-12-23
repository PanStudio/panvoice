"""The call's router between a Pipecat pipeline and a Line. PanVoice is ears and mouth here and runs no model.

A finished user turn is a clear yes or no to a voice-approvable approval this call read out in full, an option of an open
question, or words for the agent: talk where the manifest lists it, streamed clause by clause into TTS,
else say, a short ack ("On it.", "Let me check.") and the answer when it comes back. Line events speak cards, run outcomes and the
answers this call is owed. The phone's call screen gets the call state, the open card and what to say over
the data channel, and its Approve, Deny and option taps come back through tap().
"""

import asyncio
import difflib
import re
import time
from collections.abc import Callable, Coroutine, Sequence
from dataclasses import dataclass
from typing import Any

from loguru import logger
from pipecat.frames.frames import (
    BotStartedSpeakingFrame,
    BotStoppedSpeakingFrame,
    DataFrame,
    EndWorkerFrame,
    ErrorFrame,
    Frame,
    InterruptionFrame,
    LLMContextFrame,
    LLMContextUserTurnFrame,
    OutputTransportMessageUrgentFrame,
    TTSSpeakFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
    VADUserStartedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor

from panvoice.agents import AGENTS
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
_HELP_RE = re.compile(
    r"^(?:(?:hey|ok|okay|so|um|uh|panos)\s+)*(?:help(?: me| please)?|what can (?:i|you) (?:say|do)|what do i say"
    r"|how does (?:this|it|this call) work|how do i use (?:this|it))$"
)
# What a call can do, by the commands that allow it: the spoken help answer and the call screen's hint line.
_GUIDE = (
    ({"talk", "say"}, "Ask me anything or tell me what to do.", "Ask or tell me anything"),
    ({"decide"}, "Say yes or no to an approval.", "Yes or no to approve"),
    ({"interrupt"}, "Say stop to stop a run.", "Stop"),
)
# How each agent names itself on a call.
AGENT_NAMES = {spec.id: spec.call_name for spec in AGENTS}
_OPENING_WAIT = 0.05  # seconds for the cards and pages PanCode replays at attach to arrive before a greeting
# Short acks, rotated so the call never sounds canned: a question gets a look-up, an instruction a go-ahead.
QUESTION_ACKS = ("Let me check.", "One sec.", "Let me see.")
TASK_ACKS = ("On it.", "Sure thing.", "Got it.")
_BARE_ACK_RE = re.compile(r"(on it|sure( thing)?|got it|ok(ay)?|one sec(ond)?|let me (check|see|look))[.!]?", re.I)
_QUESTION_RE = re.compile(r"(what|what's|how|why|where|when|who|which|is|are|was|were|can|could|do|does|did|have|has)\b", re.I)
_ACK_AFTER = 0.02  # seconds for an immediate or local-IPC reply to beat the cached ack without stalling slow models
_TURN_FOLLOWS = 0.1  # seconds within which a finished turn's words follow the end of its speech
_TAP = "That one needs a tap on your screen. Please tap Approve or Deny."
_DEAF = "I can't hear you right now. Use the text thread, or call me again."
_DONE = ("idle", "ended")
_STILL_AFTER = 8.0  # seconds without an answer before the call says it is still there


def greeting(name: str) -> str:
    return f"{name} here. What do you need?"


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


def _speakable(text: str) -> bool:
    return len(text) > 1 and not (_SHELL_RE.search(text) or _CODEISH_RE.search(text))


def format_verdict_speech(approval: Approval, allow: bool) -> str:
    """Say what was decided, so a yes that reached the wrong card is heard at once."""
    about = next((s for s in approval.consequence if _speakable(s)), "").strip().rstrip(".")
    return f"{'Approved' if allow else 'Denied'}: {f'{about[:1].lower()}{about[1:]}' if about else f'the {approval.tool} request'}."


def format_approval_speech(approval: Approval, can_decide: bool = True) -> str:
    # A command line, a path or the bare tool name stays on the screen; the tool and its class say enough aloud.
    reason = approval.reason.strip().rstrip(".")
    lines = (f"{reason[:1].upper()}{reason[1:]}.", *approval.consequence)
    spoken = [s if s[-1] in ".?!" else f"{s}." for s in lines if s[:-1] != approval.tool and _speakable(s)]
    ask = "Say yes to approve or no to deny." if voice_approvable(approval) else "Please tap Approve or Deny on your screen."
    if not can_decide:
        ask = "This call can't answer it, so it waits for an answer in the terminal."
    return " ".join([f"Approval needed for {approval.tool}, {approval.action_class.replace('_', ' ')}.", *spoken, ask])


def format_question_speech(questions: tuple[Question, ...]) -> str:
    parts: list[str] = []
    for q in questions:
        if text := q.question.strip():
            parts.append(text if text[-1] in ".?!" else f"{text}.")
        if q.options:
            parts.append(f"Options: {', '.join(opt.label for opt in q.options)}.")
    return " ".join(parts) or "I have a question for you."


@dataclass
class CardPlayedFrame(DataFrame):
    """Follows a card's speech through the pipeline, behind its audio.

    An interruption drops it with the audio still queued, so it reaches CardPlayed only when the card played to its end.
    """

    card_id: str
    on_played: Callable[[str], None]


class CardPlayed(FrameProcessor):
    """The end of the pipeline, after the transport's output: tells the bridge a card was read out in full."""

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)
        if isinstance(frame, CardPlayedFrame):
            frame.on_played(frame.card_id)
        await self.push_frame(frame, direction)


class LineBridge(FrameProcessor):
    """Takes finished user turns from the user aggregator and speaks through the TTS after it."""

    def __init__(
        self,
        line: Line,
        manifest: Manifest,
        pages: Sequence[tuple[str, str]] = (),
        on_heard: Callable[[str], None] = lambda _page_id: None,
    ) -> None:
        super().__init__()
        self._opening = pages  # (pageId, text) the hub delivered and this call speaks before anything else
        self._pages = {page_id for page_id, _ in pages}
        self._on_heard = on_heard  # told each page id once its speech has played to the end
        self._playing: list[str] = []  # pages spoken but not yet played out
        self._line = line
        self._agent_name = AGENT_NAMES.get(line.target.agent, "Your agent")
        self._manifest = manifest
        self._approvals: dict[str, Approval] = {}
        self._questions: dict[str, tuple[Question, ...]] = {}
        self._phase = ""
        self._talk: Talk | None = None
        self._acks = 0
        self._owed = False  # a say or steered talk whose answer this call speaks when it arrives
        self._answered = False  # that answer was spoken
        self._requests = 0  # counts what this call asked for
        self._screen = ""  # the owed turn's latest screen text, spoken as a gist when no response was
        self._user_speaking = False
        self._held: list[tuple[str, str]] = []  # event speech that waits for the user to finish, with its card's id
        self._early: list[str] = []  # answers the agent spoke while a card was still open
        self._deciding = ""  # the card this call is deciding now
        self._asking = ""  # the card that is the last thing this call said, or empty once anything else is said
        self._asked_at: float | None = None  # when that card finished playing
        self._utterance = 0  # counts what this call says
        self._begun: set[str] = set()  # cards whose speech at least started, whatever was said since
        self._talking_since: float | None = None  # when the caller began the words now being recognised
        self._spoken = False
        self._routing = self._bot_speaking = False
        self._screen_sent: dict[str, Any] = {}
        self._tasks: set[asyncio.Task[None]] = set()

    def start(self) -> None:
        """Start speaking line events, opening with a page, an open card or a greeting; call once the phone is connected."""
        self._spawn(self._consume_events())
        self._spawn(self._greet())

    async def _greet(self) -> None:
        await asyncio.sleep(_OPENING_WAIT)
        if not self._spoken:
            await self._speak(greeting(self._agent_name))
        await self._publish()

    async def cleanup(self) -> None:
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        await super().cleanup()

    def _spawn(self, coro: Coroutine[None, None, None]) -> None:
        task = asyncio.create_task(coro)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)

    async def _speak(self, text: str, card_id: str = "") -> None:
        if text.strip():
            self._spoken = True
            self._utterance += 1
            self._asking, self._asked_at = card_id, None
            await self.push_frame(TTSSpeakFrame(text=text))
            if card_id:
                self._begun.add(card_id)
                reading = self._utterance  # an earlier reading of the same card, still queued, must not count for this one
                await self.push_frame(CardPlayedFrame(card_id, lambda played: self._card_played(played, reading)))

    def _card_played(self, card_id: str, reading: int) -> None:
        if reading == self._utterance and card_id in self._begun:
            self._asked_at = time.monotonic()

    def _asked(self, since: float) -> str | None:
        """The card a yes or no answers: the last thing said, heard to its end when the caller began to speak."""
        return self._asking if self._asking and self._asked_at is not None and self._asked_at <= since else None

    async def _read_again(self, card_id: str) -> None:
        card = self._approvals.get(card_id)
        text = format_approval_speech(card, "decide" in self._manifest.commands) if card else format_question_speech(self._questions[card_id])
        await self._speak(f"Let me read that one out first. {text}", card_id)

    async def cannot_hear(self) -> None:
        """Say that speech recognition failed, so the caller is not left talking into silence."""
        await self._speak(_DEAF)

    async def _speak_page(self, page_id: str, text: str) -> None:
        self._playing.append(page_id)
        await self._announce(text)

    async def _announce(self, text: str, card_id: str = "") -> None:
        self._spoken = True
        if self._user_speaking:
            self._held.append((text, card_id))
        else:
            await self._speak(text, card_id)

    async def _release_held(self) -> None:
        if not self._user_speaking:
            held, self._held = self._held, []
            for text, card_id in held:
                await self._speak(text, card_id)

    async def _release_held_unless_answered(self) -> None:
        # The finished turn follows this frame at once; its answer is spoken before anything that arrived meanwhile.
        await asyncio.sleep(_TURN_FOLLOWS)
        if not self._routing:
            await self._release_held()

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)
        if isinstance(frame, (LLMContextUserTurnFrame, LLMContextFrame)):
            if isinstance(frame, LLMContextUserTurnFrame) and not frame.speculation and frame.text.strip():
                since, self._talking_since = self._talking_since, None
                self._routing = True
                self._spawn(self._route(frame.text.strip(), time.monotonic() if since is None else since))
            return
        if isinstance(frame, InterruptionFrame) and self._talk is not None:
            await self._talk.cancel()
        elif isinstance(frame, (BotStartedSpeakingFrame, BotStoppedSpeakingFrame)):
            self._bot_speaking = isinstance(frame, BotStartedSpeakingFrame)
            if not self._bot_speaking:
                # A page counts as heard once the speech it was part of played out; a hangup during it leaves it unheard.
                for page_id in self._playing:
                    self._on_heard(page_id)
                self._playing.clear()
            await self._publish()
        elif isinstance(frame, VADUserStartedSpeakingFrame):
            # A late transcript can open a second turn for words spoken in the first, so the voice sets the time.
            if not self._user_speaking:
                self._talking_since = time.monotonic() - frame.start_secs
        elif isinstance(frame, ErrorFrame):
            if self._asked_at is None:
                self._begun.discard(self._asking)  # speech may have failed, so this card is not known to be heard
        elif isinstance(frame, UserStartedSpeakingFrame):
            self._user_speaking = True
        elif isinstance(frame, UserStoppedSpeakingFrame):
            self._user_speaking = False
            self._spawn(self._release_held_unless_answered())
        await self.push_frame(frame, direction)

    def _owe_answer(self) -> None:
        self._owed, self._answered, self._screen = True, False, ""
        self._requests += 1
        self._spawn(self._break_silence(self._requests))

    async def _break_silence(self, request: int) -> None:
        """Say once that a slow answer is still coming. Never after an open card: a yes answers the last thing said."""
        await asyncio.sleep(_STILL_AFTER)
        quiet = not (self._user_speaking or self._bot_speaking or self._routing or self._approvals or self._questions)
        if request == self._requests and self._owed and not self._answered and quiet:
            await self._speak("Still working on it.")

    async def _publish(self) -> None:
        """Send the call screen its state, open card and hints, when any of them changed."""
        cmds = self._manifest.commands
        card: dict[str, Any] | None = None
        if self._approvals:
            a = next(reversed(self._approvals.values()))
            card = {"id": a.request_id, "kind": "approval", "title": f"{a.tool} · {a.action_class.replace('_', ' ')}",
                    "text": a.reason, "voice": "decide" in cmds and voice_approvable(a), "tap": "decide" in cmds}
        elif self._questions:
            request_id, questions = next(reversed(self._questions.items()))
            options = [o.label for o in questions[0].options] if len(questions) == 1 and not questions[0].multi_select else []
            card = {"id": request_id, "kind": "question", "title": "Question", "text": questions[0].question,
                    "options": options if "reply" in cmds else [], "voice": "reply" in cmds}
        screen = {
            "type": "panos",
            "name": self._agent_name,
            "state": "speaking" if self._bot_speaking else "thinking" if self._routing or self._owed else "listening",
            "card": card,
            "notice": self._manifest.notice,
            "hints": " · ".join([hint for need, _, hint in _GUIDE if need & cmds] + ["Help"]),
        }
        if screen != self._screen_sent:
            self._screen_sent = screen
            await self.push_frame(OutputTransportMessageUrgentFrame(message=screen))

    async def tap(self, message: dict[str, Any]) -> None:
        """An Approve, Deny or option tap on the call screen. A tap decides any card, voice-approvable or not."""
        request_id, cmds = str(message.get("id")), self._manifest.commands
        try:
            if request_id in self._approvals and "decide" in cmds:
                await self._decide(request_id, message.get("allow") is True)
            elif request_id in self._questions and "reply" in cmds and isinstance(option := message.get("option"), str):
                await self._line.reply(request_id, (Answer(options=(option,)),))
                self._questions.pop(request_id, None)
                await self._speak("Sent.")
        except LineError as exc:
            await self._speak(str(exc))
        await self._publish()

    async def _decide(self, card_id: str, allow: bool) -> None:
        card, self._deciding = self._approvals[card_id], card_id
        try:
            await self._line.decide(card_id, allow)
        finally:
            self._deciding = ""
        self._approvals.pop(card_id, None)
        await self._speak(format_verdict_speech(card, allow))
        await self._card_settled(allow)

    async def _card_settled(self, allowed: bool) -> None:
        """Speak what the agent said while cards were open once all are approved. After a no it is not true, so drop it."""
        if not allowed:
            self._early.clear()
        elif not self._approvals:
            early, self._early = self._early, []
            for text in early:
                await self._answer(text)

    async def _answer(self, text: str) -> None:
        self._answered = True
        self._owed = self._phase not in _DONE
        await self._announce(text)

    async def _no_control(self) -> None:
        await self._speak(f"{self._manifest.holder} has control of this session, so I can't do that from here. How to hand it over is on your screen.")

    async def _verdict(self, allow: bool, asked: str | None) -> None:
        """Take a yes or no for the card the caller was asked about, or read a card out so it can be answered."""
        if self._manifest.holder:
            return await self._no_control()
        by_voice = lambda card_id: "decide" in self._manifest.commands and voice_approvable(self._approvals[card_id])
        if asked in self._approvals:
            if not by_voice(asked):
                return await self._speak(_TAP)
            return await self._decide(asked, allow)
        # No open card was the last thing the caller heard in full, so the answer may be to something else.
        newest = next(reversed(self._approvals))
        await (self._read_again(newest) if by_voice(newest) else self._speak(_TAP))

    async def _route(self, text: str, since: float) -> None:
        cmds = self._manifest.commands
        logger.debug("Routing user turn: {!r}", text)
        self._routing = True
        await self._publish()
        try:
            if _HELP_RE.match(_norm(text)):
                return await self._speak(" ".join(say for need, say, _ in _GUIDE if need & cmds) or "This call can only listen.")
            # Stop words interrupt a run; while the session is idle there is nothing to stop, so they are just words.
            if ("interrupt" in cmds or self._manifest.holder) and self._phase not in ("", *_DONE) and _norm(text) in _STOP:
                if self._manifest.holder:
                    return await self._no_control()
                await self._line.interrupt()
                self._owed = False
                return await self._speak("Stopped.")
            asked, verdict = self._asked(since), yes_or_no(text)
            question_id, questions = next(reversed(self._questions.items()), ("", ()))
            q = questions[0] if len(questions) == 1 else None
            label = match_option(text, q) if q else None
            # Free text answers a question unless talk is there to discuss a question that has options.
            answers = "reply" in cmds and q is not None and bool(label or (q.allow_free_text and not (q.options and "talk" in cmds)))
            if self._approvals:
                if verdict is not None and not (answers and asked == question_id):
                    return await self._verdict(verdict, asked)
                # Without talk nothing could discuss the card, and a say would only queue behind it.
                if verdict is None and "talk" not in cmds and "decide" in cmds and voice_approvable(next(reversed(self._approvals.values()))):
                    return await self._read_again(next(reversed(self._approvals)))
            if questions:
                if answers:
                    # An option may be named before the question ends; anything else needs the question heard.
                    named = label and verdict is None and question_id in self._begun
                    if asked != question_id and not named:
                        return await self._read_again(question_id)
                    await self._line.reply(question_id, (Answer(options=(label,)) if label else Answer(text=text),))
                    self._questions.pop(question_id, None)
                    return await self._speak("Sent.")
                if "talk" not in cmds:
                    return await self._speak("Please answer the open question on your screen.")
            await self._release_held()
            if "talk" in cmds:
                self._talk = talk = await self._line.talk(text, "voice")
                self._spawn(self._settle(talk))
                clauses = aiter(talk)
                first = asyncio.ensure_future(anext(clauses, None))
                try:
                    # A slow model leaves the caller in silence; the cached ack plays in a few milliseconds.
                    acked = not (await asyncio.wait({first}, timeout=_ACK_AFTER))[0]
                    if acked:
                        await self._speak(self._ack(text))
                    clause = await first
                    if acked and clause is not None and _BARE_ACK_RE.fullmatch(clause.strip()):
                        clause = await anext(clauses, None)  # the agent's own "On it." after ours would be a stutter
                finally:
                    first.cancel()
                while clause is not None:
                    await self._speak(clause)
                    clause = await anext(clauses, None)
            elif "say" in cmds:
                # The ack is spoken while PanCode takes the say, which costs 100 to 500 ms on its own.
                owed = self._owed, self._answered, self._screen
                self._owe_answer()
                await self._speak(self._ack(text))
                try:
                    # Once the last answer was spoken the agent is only writing it down, so the wait is short.
                    if await self._line.say(text) == "queued" and not owed[1]:
                        await self._speak("I'll do that next. Say stop to drop everything.")
                except LineError:
                    # A refused say owes nothing new; the answer of a turn still running stays owed.
                    self._owed, self._answered, self._screen = owed
                    raise
            else:
                await self._speak("This call can only listen.")
        except LineError as exc:
            await self._speak(str(exc))
        except Exception:
            logger.exception("Routing a user turn failed")
        finally:
            self._routing = False
            await self._release_held()
            await self._publish()

    def _ack(self, text: str) -> str:
        pool = QUESTION_ACKS if text.rstrip().endswith("?") or _QUESTION_RE.match(text.strip()) else TASK_ACKS
        self._acks += 1
        return pool[(self._acks - 1) % len(pool)]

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
        for page_id, text in self._opening:
            await self._speak_page(page_id, text)
        try:
            async for event in self._line.events():
                match event:
                    case Phase(phase=phase):
                        self._phase = phase
                        if phase in _DONE and self._owed and (self._answered or self._screen):
                            self._owed = False
                            if not self._answered:
                                await self._announce(spoken_gist(self._screen))
                        elif phase == "idle" and self._line.target.agent != "pancode":
                            self._owed = False  # an ACP turn that ended with nothing to say, such as a denied Codex command
                    case Said(text=text, kind="response") if self._owed:
                        # An ACP agent can speak and ask in one step: "I added it", before anyone allowed it. PanCode's
                        # open card may be another worker's, so its answers do not wait.
                        if self._approvals and self._line.target.agent != "pancode":
                            self._early.append(text)
                        else:
                            await self._answer(text)
                    case Said(text=text, kind="screen") if self._owed:
                        self._screen = text
                    case ApprovalOpened(approval=a) if a.request_id not in self._approvals:
                        self._approvals[a.request_id] = a
                        await self._announce(format_approval_speech(a, "decide" in self._manifest.commands), a.request_id)
                    case ApprovalClosed(request_id=request_id, status=status):
                        known = self._approvals.pop(request_id, None)
                        self._held = [(text, card_id) for text, card_id in self._held if card_id != request_id]
                        if known and request_id != self._deciding:  # answered elsewhere, or cancelled
                            await self._card_settled(status == "granted")
                    case QuestionOpened(request_id=request_id, questions=questions) if request_id not in self._questions:
                        self._questions[request_id] = questions
                        await self._announce(format_question_speech(questions), request_id)
                    case QuestionClosed(request_id=request_id):
                        self._questions.pop(request_id, None)
                        self._held = [(text, card_id) for text, card_id in self._held if card_id != request_id]
                    # A completion is news unless the answer this call is owed will cover it; a failure always is.
                    case RunEvent(kind="run.completed" | "run.failed" as kind) if kind == "run.failed" or not self._owed:
                        await self._announce(event.summary())
                    case Page(page_id=page_id, text=text) if page_id not in self._pages and event.expires_at > time.time():
                        self._pages.add(page_id)
                        await self._speak_page(page_id, text)
                    case ManifestChanged(manifest=manifest):
                        self._manifest = manifest
                    case Closed():
                        # Nobody is left to talk to: say so, let it play out and end the call.
                        await self._speak("The session has closed.")
                        await self.push_frame(EndWorkerFrame(reason="session closed"))
                await self._publish()
        except Exception:
            logger.exception("Line event consumer failed")
