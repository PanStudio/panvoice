# PanVoice

**Call your coding agent from your phone. Panos answers.**

PanVoice puts a coding-agent session on your phone, over your tailnet. When an
agent needs a decision, your phone can alert you. Tap **Call** to talk it
through, **Reply** to text from a meeting, or **Approve** to unblock it in one
tap.

Everything runs at home. Speech is recognized and spoken on your own hardware.
PanVoice is ears and mouth only: it runs no language model, so every answer
you hear comes from the agent itself.

PanVoice is a companion to [PanCode](https://github.com/panmorphic/pancode) and
also drives Claude Code and Codex sessions over ACP, with early support for
GitHub Copilot and Antigravity.

- **Check in** on a long run without opening a laptop.
- **Give direction** hands-free: "run the tests", "stop", "yes".
- **Think it through** out loud with the agent.
- **Handle an escalation** when the agent pages you or asks for a decision.

## Install

PanVoice targets Linux with systemd user services,
[uv](https://docs.astral.sh/uv/), and Tailscale on both the machine and the
phone. On WSL, systemd user services must be enabled; if `tailscale` is not on
`PATH`, PanVoice falls back to `tailscale.exe` (including
`/mnt/c/Program Files/Tailscale/tailscale.exe`). Native Windows and macOS are
not verified targets. Speech runs on the CPU and the daemon holds about 1.3 GB
of memory with its voices loaded.

```bash
uv tool install --python 3.12 git+https://github.com/panmorphic/panvoice
panvoice install
# open the printed https://<machine>.<tailnet>.ts.net on your phone
```

`panvoice install` writes `~/.config/panvoice/env` (mode 0600) with your
Tailscale login as the only allowed user, writes `panvoice.service` under
`~/.config/systemd/user/`, runs `systemctl --user daemon-reload`,
`enable panvoice.service`, and `restart panvoice.service`, publishes the port
with `tailscale serve --bg`, and prints preflight findings. It uses HTTPS port
443, or 8443 when another app such as the PanCode GUI already holds 443, and
stops without changing anything when both are taken.

- `--dry-run` previews planned file writes and service/Serve changes without
  modifying the unit, env file, or Tailscale Serve; it may still run read-only
  queries (`tailscale status --json` when Tailscale is present, and in human
  mode preflight probes for `loginctl` and Lemonade `/models`; `--dry-run --json`
  skips preflight).
- `--force` replaces an existing unit file and restarts the running service so
  upgrades or port changes take effect immediately (without `--force`, an
  existing unit is left untouched).
- `--allow`, `--port`, `--no-start`, and `--no-serve` adjust the install.
- Run `loginctl enable-linger $USER` so the user service stays up after you
  log out.

The first start downloads the speech models, and the port opens only once they
are loaded. On the phone, add the page to the home screen and tap **Alerts** to
enable Web Push; iOS delivers Web Push only to an installed PWA.

## Agents

PanVoice keeps one catalog of agents (`src/panvoice/agents.py`). The Inbox
**Agent** picker always lists **PanCode** first (even when no sessions are
running) plus any installed ACP adapters.

### PanCode (join-only via attach)

PanVoice joins PanCode sessions you started; it never starts or stops them over
ACP. Selecting **PanCode** in the Agent picker shows `/attach pair` guidance
and a **Go to live sessions** button without loading ACP projects or history.

- In a PanCode terminal, run `/attach pair` to make the session **callable**.
  `/attach off` hangs up every line.
- **Control**: PanCode 0.9.14 lets one client at a time give a session work,
  stop it, or answer its approvals and questions, and that starts as the
  terminal. Until you hand control over, the phone can only ask. The app shows
  the command to type in the terminal: `/attach handover <link-id>`. PanVoice
  gives control back to the terminal when you stop watching the session.
- **Callable vs watched**: a callable PanCode session can take a direct
  **Call**, but it is not **watched** (no inbox stream or Web Push) until you
  tap **Watch** or open **Reply**. Opening **Reply** starts the watch
  automatically (and sending awaits or retries it once without double-sending),
  keeping your draft with the refusal reason if watching fails.
- Watch-based pushes cover approvals, questions, pages, and run
  completed/failed updates subject to each device's Settings preferences.
- **Call**: capabilities follow the session's granted attach role and
  advertised `Manifest`. Where PanCode's manifest includes them (for example
  PanCode 0.9.9+ under `/attach pair`), a call can stream Panos's reply
  (`talk`) and use `page` / `page.ack`, `ask`, `brief`, `interrupt`, `decide`,
  and `reply`. When first words are not immediate, the call plays a short
  ack ("Let me check.", "On it.", etc.). Sessions whose manifest lacks `talk`
  (including attach v1) fall back to `say` when granted.
- **Reply**: the same line as text in the phone app or from a terminal with
  `panvoice text <session-id>`.
- Remote PanCode sessions: list their SSH hosts in `PANVOICE_HOSTS`.
- A watched session whose line closed stays listed until you tap **Reconnect**
  or **Forget** (**Stop watching**).

### Claude Code, Codex, Copilot and Antigravity (daemon-owned ACP)

Install what each agent you use needs, and sign in to the agent itself:

```bash
npm install -g @agentclientprotocol/claude-agent-acp   # Claude Code
npm install -g @agentclientprotocol/codex-acp          # Codex
npm install -g @github/copilot                         # GitHub Copilot
```

Antigravity needs only its own `agy` command. The npm packages run on Node.js. The service finds the `node` that npm installed
them with, including one from a version manager such as nvm. If there is none,
`panvoice status` lists `node` as missing.

PanVoice cannot attach to one of these agents already running in a terminal. It
starts its own subprocesses from Inbox: pick an installed adapter and a git
repository (up to two levels under `$HOME` or `PANVOICE_PROJECTS`), then start
a new session or resume an earlier one when that adapter reports resumable
history.

- **Required approval modes**: PanVoice enforces `default` for Claude Code and
  Antigravity, `read-only` for Codex and `agent` for Copilot on session start,
  and aborts with `LineError` if the adapter refuses the mode switch.
- **Early support**: Copilot and Antigravity start, answer, speak, ask for
  approval and resume. Antigravity does not always ask before it edits a
  project file, so watch what you ask it to change. In some sessions it does
  not use the `speak` tool; the call then reads the start of its answer.
- **Call**, **Reply**, and **Approve**: ACP lines implement the `Line`
  manifest `{say, brief, interrupt, decide}`. PanVoice gives daemon-started
  ACP sessions a `speak` tool via `panvoice mcp` so they can speak concise
  results (otherwise the call reads the cleaned first sentence); `panvoice mcp`
  is only that speak tool, not an attach mechanism.
- **Limitations vs PanCode**: no `talk` streaming, no `ask` side questions, no
  structured `reply` questions, no `page` / `page.ack` (calling unsupported
  methods on `AcpLine` raises `LineError`), no mid-turn steering: what you say
  during a turn is sent when it ends, and "stop" drops it.
- **Restarts**: sessions that were live when the daemon stopped are resumed when
  it starts again, watched ones included. A request that was still running is
  lost; ask again.

## Approvals

A spoken yes answers only routine approvals. Destructive, system-changing, and
unclassified actions always wait for a tap on the screen, and so does anything
PanVoice cannot check. It looks at the action, never the words.

A yes or no counts only when a card is the last thing the call said and you
heard it to the end. If you speak over the card, or anything else is said after
it, PanVoice reads the card out again and takes your next answer. It then says
what it approved or denied.

**Claude Code, Codex, Copilot and Antigravity.** A yes can approve:

- shell commands PanVoice recognises in full: running tests, linters, type
  checks and builds, looking at git, and reading or searching project files. The
  list is `src/panvoice/commands.py`. Pipes, chained commands, substitution,
  redirection, unlisted flags and everything else need a tap.
- reading or editing a named file in the project.

Files outside the project, web requests, the agent's own search tool, `.git`,
and files likely to hold secrets, such as `.env` or a private key, need a tap.
PanVoice judges those files by name, so a secret in an ordinary file is not
noticed. Every Antigravity command needs a tap, because PanVoice does not read
the form it sends them in.

Speaking on the call needs no approval: PanVoice lets an agent use its own
`speak` tool, once per request.

**PanCode.** A yes can approve an edit to a project file or a dispatch. Shell
commands need a tap, because PanCode sends only a shortened preview of them.

## Phone Settings and battery behavior

The third tab is **Settings** (`#settings`; `#voices` still deep-links to the
Voices section inside Settings). It separates per-device controls from shared
daemon state:

- **This device (local)**
  - **Silent mode** (default off): requests no sound or vibration
    (`quiet: true`) for visible Web Push notifications on this device. It does
    not mute voice calls.
  - **Battery-friendly mode** (default off): stops the 15-second foreground
    session refresh timer immediately while keeping live SSE updates, manual
    **Refresh**, and the single refresh on open or resume. Turning it off
    restores one foreground interval when visible.
  - **Push notification types** (all on by default): `approval`, `question`,
    `page`, `run.completed`, and `run.failed`. Disabled kinds are skipped on
    the daemon per subscription before Web Push delivery so opted-out devices
    are not woken.
  - **Alerts & sync**: preferences save locally (when browser storage is
    available) without requesting notification permission until you explicitly
    tap **Alerts**. If syncing enrollment or preference changes to the daemon
    fails (or the browser subscription lookup rejects), Settings shows **Retry**
    rather than claiming synced and preserves the pending state across reloads
    when browser storage is working.
- **Shared on daemon**
  - **Watched sessions**: **Watch** or **Stop watching** any listed session
    (preserving SSH host). Stopping a watch clears pending cards for that
    session without ending the agent process.
  - **Voices**: pick one of ten Phonon voices per agent (PanCode `Russell`,
    Claude Code `Hadley`, Codex `Miles`, Copilot `Harper`, Antigravity `Easton`
    by default), stored in `voice.json` in the state directory.
- **Background lifecycle**: hiding or closing the page (`visibilitychange`
  hidden / `pagehide`) closes the SSE stream, stops foreground polling and
  voice previews, and synchronously tears down any active call (mic tracks,
  `AudioContext`, wake lock, WebRTC peer/data channel). When backgrounded with
  no call, Web Push is the only wake path.

### Checking on a real phone

The repository's `pytest` suite covers fake agents (`fake_pancode.py`,
`fake_acp.py`) and server-side behavior; browser checks are not part of
`pytest`, and nothing here measures real-phone radio, OS notification sound,
or battery drain. On your phone, verify four things:

1. **Silent mode**: if OS/browser notifications are allowed to make sound or
   vibrate, trigger a normally audible push (for example an approval or normal
   page) with Silent off (expect sound/vibration) and again with Silent on
   (expect a visible notification with no sound or vibration, while a voice
   call still plays audio normally).
2. **Disabled kind**: turn off one kind (such as Pages), trigger it, and confirm
   no notification arrives on that phone while an enabled kind (such as
   Approvals) still does.
3. **Reload & unsynced retry**: with normal browser storage enabled, toggle a
   switch and reload the PWA (expect the switch state to persist); if you
   toggle while the daemon is unreachable, confirm the unsynced **Retry**
   banner survives reload and clears once the daemon is back and you tap
   **Retry**.
4. **Lock screen & idle battery**: start a call and lock the phone (expect the
   call to end and the OS microphone indicator to clear immediately). Leave the
   app backgrounded overnight with no call and compare Chrome/PWA battery usage
   against prior runs.

## CLI control and JSON (`--json`)

`panvoice` exposes four lifecycle commands with human output by default and a
machine-readable `v: 1` JSON envelope with `--json` (for tooling such as
PanCode's future `/voice` integration, which is not implemented in this
repository):

- `panvoice status [--json]` — read-only health check. For valid invocations,
  exits `0` with `ok: true` even when unconfigured or missing tools; `ready`
  is `true` only when `daemon == "active"`, `configured == true`, loopback TCP
  `reachable` succeeds on the unit's configured port, and `url` is a verified
  Tailscale Serve root proxy for that port (`url` is `null` if no matching
  rule exists, never guessed). `daemon` is one of `active`, `inactive`,
  `failed`, `activating`, `deactivating`, `unknown`, or `not-installed`;
  `actions` lists the available subset of `install`, `restart`, and `logs`;
  `watched` reads persisted watches from `watched.json` (not a live
  daemon query).
- `panvoice install [flags] [--json]` — writes env/unit and configures systemd
  + Tailscale Serve; returns `dry_run` and verified `url` (`null` on dry-run or
  `--no-serve`). Fails before writing config if required `systemctl` or
  `tailscale` binaries are missing.
- `panvoice restart [--json]` — runs `systemctl --user restart panvoice.service`.
- `panvoice logs [--json]` — reads up to the last 50 user journal entries via
  `journalctl --user -u panvoice.service --no-pager -n 50 -o json`; PanVoice
  filters and redacts each entry before output into fixed service/server
  lifecycle summaries or `[redacted]` with UTC timestamp and priority (never
  raw prompts, transcripts, or secrets).

For valid command arguments (excluding `argparse` usage errors), every `--json`
command prints one JSON object on stdout containing `{v: 1, ok, version, error}`
and exits `0` when `ok` is `true` or `1` when `ok` is `false` (operational
failures omit raw subprocess stderr).

```json
{
  "v": 1,
  "ok": true,
  "version": "0.1.3",
  "error": null,
  "installed": true,
  "daemon": "active",
  "configured": true,
  "reachable": true,
  "ready": true,
  "url": "https://box.tail1234.ts.net",
  "watched": [{"session": "s1", "host": null}],
  "missing": [],
  "actions": ["restart", "logs"],
  "reason": null,
  "next": null
}
```

## Voice configuration

Speech runs in the daemon on the CPU: Moonshine listens and Phonon speaks.
Variables below live in `~/.config/panvoice/env`; run `panvoice restart` after
changing them.

| Variable | Values | Default |
| --- | --- | --- |
| `PANVOICE_TTS_ENGINE` | `phonon`, `kokoro` | `phonon` |
| `PANVOICE_TTS_VOICE` | PanCode's default Phonon voice | `Russell` |
| `PANVOICE_STT_ENGINE` | `moonshine-local`, `moonshine`, `whisper` | `moonshine-local` |
| `PANVOICE_MOONSHINE_SIZE` | `tiny`, `small`, `medium` | `medium` |
| `PANVOICE_STT_KEYTERMS` | comma-separated words to listen for | none |

`kokoro`, `moonshine`, and `whisper` run on a Lemonade server at
`PANVOICE_LEMONADE_URL` (default `http://127.0.0.1:13305/api/v1`). PanVoice
also falls back to it when an in-process engine cannot start.

## Developing and adding an agent

### Layout

- `src/panvoice/agents.py` — single static catalog (`AgentSpec`, `AGENTS`, `ACP_AGENTS`)
- `src/panvoice/line.py` — `Line` protocol, `Manifest`, events, and `LineError`
- `src/panvoice/pancode.py` — PanCode attach v1/v2 `Line` implementation
- `src/panvoice/acp.py` — ACP `Line`, subprocess manager, permissions, `/api/agents` router
- `src/panvoice/commands.py` — the shell commands a spoken yes may approve
- `src/panvoice/server.py`, `push.py` — FastAPI daemon, `WatchHub`, WebRTC offers, per-device Web Push
- `src/panvoice/cli.py`, `control.py` — CLI entry point and `status`/`install`/`restart`/`logs` control surface
- `src/panvoice/voice/` — Pipecat call pipeline, `LineBridge`, STT/TTS, turn-taking
- `web/` — zero-build PWA (`index.html`, `app.js`, `api.js`, `call.js`, `start.js`, `settings.js`, `voices.js`, `push.js`, `sw.js`)

### Adding an agent

1. Add an `AgentSpec` entry in `src/panvoice/agents.py` (id, display/call
   names, `mode` `"attach"` or `"acp"`, default voice, executable, env
   override, install hint, optional `required_mode`, and join guidance).
   `/api/agents`, `/api/voice`, `voice/bridge.py`, `voice/tts.py`, and
   `panvoice install` preflight all read from this catalog.
2. For an ACP stdio adapter (`mode="acp"`), `acp.py` picks it up via
   `ACP_AGENTS`; set `required_mode` if it needs a non-auto-approve mode and
   handle any adapter-specific config in `acp.py`.
3. For a non-ACP or attach-style agent, implement the `Line` protocol in
   `src/panvoice/line.py`, return only the commands it supports in `Manifest`,
   raise `LineError` for unsupported methods, and wire line opening in
   `server.py`.

### Tests

```bash
uv run python -m pytest tests
```

The test suite uses `tests/fake_pancode.py` and `tests/fake_acp.py` to test
attach v1/v2, ACP modes and permissions, `WatchHub` / SSE / push auth, and
voice picks without live agents, model downloads, or real Web Push delivery.
Real-phone audio, OS notifications, and battery behavior must be verified on a
device using the checklist above.

`uv run python scripts/latency.py --agent claude` measures a spoken turn stage
by stage, on its own daemon, with a headless phone. `--agent fake` needs no
account; the other agents use their own quota.

## Limits

- One operator. `PANVOICE_ALLOW` lists the Tailscale logins that may use the
  daemon; everyone else gets a 403, and nothing is served outside the tailnet.
- English speech only.
- A call reads prose aloud and keeps code, paths, and diffs on the screen.

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
