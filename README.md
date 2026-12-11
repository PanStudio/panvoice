# PanVoice

**Call your coding agent from your phone. Panos answers.**

PanVoice puts a coding-agent session on your phone, over your tailnet. When the
agent needs a decision, your phone buzzes. Tap **Call** to talk it through,
**Reply** to text from a meeting, or **Approve** to unblock it in one tap.

Everything runs at home. Speech is recognized and spoken on your own hardware.
PanVoice is ears and mouth only: it runs no language model, so every answer
you hear comes from the agent itself.

PanVoice is a companion to [PanCode](https://github.com/PanStudio/pancode) and
also drives Claude Code and Codex sessions.

- **Check in** on a long run without opening a laptop.
- **Give direction** hands-free: "run the tests", "stop", "yes".
- **Think it through** out loud with the agent.
- **Handle an escalation** when the agent pages you or asks for a decision.

## Install

You need Linux with systemd user services, [uv](https://docs.astral.sh/uv/),
and Tailscale on both the machine and the phone. Speech runs on the CPU and the
daemon holds about 1.3 GB of memory with its voices loaded.

```bash
uv tool install --python 3.12 git+https://github.com/PanStudio/panvoice
panvoice install
# open the printed https://<machine>.<tailnet>.ts.net on your phone
```

`panvoice install` writes `~/.config/panvoice/env` (mode 0600) with your
Tailscale login as the only allowed user, writes and starts the
`panvoice.service` user unit, publishes it with `tailscale serve`, and prints
what is missing on the machine. `--dry-run` shows every step without taking it;
`--allow`, `--port`, `--no-start`, `--no-serve` and `--force` adjust it. Run
`loginctl enable-linger $USER` so the daemon keeps running after you log out.

The first start downloads the speech models, and the port opens only once they
are loaded. On the phone, add the page to the home screen and turn notifications on
in the app; iOS delivers Web Push only to an installed app.

## What works in v0.1.0

### PanCode

In the PanCode session, run `/attach pair`. The session then shows up in the
app; **Watch** it to get its pushes. `/attach off` hangs up every line.
PanVoice joins PanCode sessions you started; it does not start one. A session
whose line closed stays in the inbox until you tap **Reconnect** or **Forget**.

- Push for every approval and question, a quiet push when a run finishes or
  fails, and a page when Panos judges something worth your attention.
- **Call**: speak an instruction or a question and Panos answers in his own
  words. Say "stop" to interrupt a run, "yes" or "no" to an approval, or name
  an option to answer a question.
- **Reply**: the same line as text, from the app or from a terminal with
  `panvoice text <session-id>`.
- Sessions on other machines: list their ssh hosts in `PANVOICE_HOSTS`.

PanCode 0.9.9 streams Panos's answer into the call as he writes it (`talk`)
and can page you. When his first words take longer than 0.4 s, the call fills
the gap with a short ack ("Let me check." for a question, "On it." or "Sure
thing." for a request) so you are never left in silence. With an older PanCode whose attach manifest lacks `talk`, a
call says "On it." and speaks the answer when the turn finishes.

### Claude Code and Codex

Install the adapter for each agent you use, and sign in to the agent itself:

```bash
npm install -g @agentclientprotocol/claude-agent-acp   # Claude Code
npm install -g @agentclientprotocol/codex-acp          # Codex
```

PanVoice cannot join a session that is running in a terminal. It starts its
own: in the app pick the agent and a project, then start a new session or
resume an earlier one from that project's history. Projects are the git
repositories up to two levels under your home directory, or under the roots in
`PANVOICE_PROJECTS`.

- **Call** and **Reply** work as with PanCode. The agent speaks its result
  through a `speak` tool PanVoice gives it; when it does not, the call speaks
  the first sentence of the written answer.
- Push and **Approve** for every permission request, with the command or file
  on the card. Claude Code runs in its manual permission mode, so every edit
  and command asks. Codex runs in its "Ask for approval" mode, which edits
  files and runs sandboxed commands inside the project without asking.
- Not supported: questions from the agent, a new instruction while a turn is
  running (say "stop" first), and sessions that survive a daemon restart.
  Resume the session from the project's history instead.

## Approvals

A spoken yes answers only routine approvals: read, write, execute and
dispatch. Destructive, system-changing and unclassified actions always wait
for a tap on the screen. The call checks the action's class, never the words.

PanCode classifies its own actions. For Claude Code and Codex, PanVoice holds
for a tap any edit outside the project and any shell command that matches a
short list of destructive patterns (`rm`, `git reset --hard`, `git push
--force`, `sudo`, package installs and the like). That list is a floor, not
PanCode's full classifier, so look at the card before you say yes to a command.

## Voice

Speech runs in the daemon on the CPU: Moonshine listens and Phonon speaks.
Each coding agent has its own voice, picked from ten in the app's Voices tab
(PanCode Russell, Claude Code Hadley, Codex Miles by default); the pick is
stored in `voice.json` in the state directory and every call uses it. The
variables below live in `~/.config/panvoice/env`; restart with
`systemctl --user restart panvoice` after a change.

| Variable | Values | Default |
| --- | --- | --- |
| `PANVOICE_TTS_ENGINE` | `phonon`, `kokoro` | `phonon` |
| `PANVOICE_TTS_VOICE` | PanCode's default Phonon voice | `Russell` |
| `PANVOICE_STT_ENGINE` | `moonshine-local`, `moonshine`, `whisper` | `moonshine-local` |
| `PANVOICE_MOONSHINE_SIZE` | `tiny`, `small`, `medium` | `medium` |
| `PANVOICE_STT_KEYTERMS` | comma-separated words to listen for | none |

`kokoro`, `moonshine` and `whisper` run on a Lemonade server at
`PANVOICE_LEMONADE_URL` (default `http://127.0.0.1:13305/api/v1`).
PanVoice also falls back to it when an in-process engine cannot start.

## Limits

- One operator. `PANVOICE_ALLOW` lists the Tailscale logins that may use the
  daemon; everyone else gets a 403, and nothing is served outside the tailnet.
- English speech only.
- A call reads prose aloud and keeps code, paths and diffs on the screen.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
