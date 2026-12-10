import {
  connectEvents,
  decideApproval,
  listSessions,
  replyQuestion,
  sayToSession,
  sessionHost,
  watchSession,
} from "./api.js";
import { CallController } from "./call.js";
import { enablePush, getPushStatus, registerServiceWorker } from "./push.js";
import { renderStartSession } from "./start.js";

const MAX_FEED_ITEMS = 60;
const SESSION_POLL_MS = 15000;

const ICON_PHONE = `<svg viewBox="0 0 24 24" width="34" height="34" fill="none"><path d="M6.6 3.8h3.1c.5 0 .9.3 1 .8l.8 3.3c.1.4 0 .9-.4 1.2l-1.8 1.5a13.2 13.2 0 0 0 4.1 4.1l1.5-1.8c.3-.4.8-.5 1.2-.4l3.3.8c.5.1.8.5.8 1v3.1c0 .9-.7 1.6-1.6 1.6C10.5 19.6 4.4 13.5 5 5.4c0-.9.7-1.6 1.6-1.6Z" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></svg>`;
const ICON_WAVE = `<svg viewBox="0 0 24 24" width="34" height="34" fill="none"><path d="M4 12v0m4-4v8m4-11v14m4-10v6m4-3v0" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"/></svg>`;
const ICON_MIC = `<svg viewBox="0 0 24 24" width="20" height="20" fill="none"><rect x="9" y="3" width="6" height="11" rx="3" stroke="currentColor" stroke-width="1.8"/><path d="M5 11a7 7 0 0 0 14 0M12 18v3m-3 0h6" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"/></svg>`;
const ICON_MIC_OFF = `<svg viewBox="0 0 24 24" width="20" height="20" fill="none"><path d="M9 9v2a3 3 0 0 0 5.1 2.1M15 9.3V6a3 3 0 0 0-5.4-1.8M5 11a7 7 0 0 0 11.5 5.4M19 11a7 7 0 0 1-.5 2.6M12 18v3m-3 0h6M3 3l18 18" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></svg>`;

const state = {
  route: { view: "call", session: null, host: null },
  sessions: [],
  sessionsError: "",
  watched: new Set(),
  callable: new Set(),
  watchedAt: new Map(),
  closeReasons: new Map(),
  watchBusy: new Set(),
  watchErrors: new Map(),
  phases: new Map(),
  approvals: new Map(),
  deciding: new Set(),
  questions: new Map(),
  replying: new Set(),
  feed: [],
  threads: new Map(),
  sseStatus: "connecting",
  pushStatus: { state: "off", subscribed: false },
  call: null,
};

const dom = {
  app: document.getElementById("app"),
  sseIndicator: document.getElementById("sse-indicator"),
  pushBtn: document.getElementById("push-btn"),
  pushBtnLabel: document.getElementById("push-btn-label"),
  toast: document.getElementById("toast"),

  viewCall: document.getElementById("view-call"),
  viewInbox: document.getElementById("view-inbox"),
  viewThread: document.getElementById("view-thread"),
  tabbar: document.getElementById("tabbar"),
  tabCall: document.getElementById("tab-call"),
  tabInbox: document.getElementById("tab-inbox"),
  tabCallLive: document.getElementById("tab-call-live"),
  tabInboxBadge: document.getElementById("tab-inbox-badge"),

  callApprovalBanner: document.getElementById("call-approval-banner"),
  callApprovalText: document.getElementById("call-approval-text"),
  callTargetSelect: document.getElementById("call-target-select"),
  callNotice: document.getElementById("call-notice"),
  callNoticeText: document.getElementById("call-notice-text"),
  callNoticeClose: document.getElementById("call-notice-close"),
  heroCallBtn: document.getElementById("hero-call-btn"),
  heroCallIcon: document.getElementById("hero-call-icon"),
  heroCallLabel: document.getElementById("hero-call-label"),
  heroCallTimer: document.getElementById("hero-call-timer"),
  callTitle: document.getElementById("call-title"),
  callSubtitle: document.getElementById("call-subtitle"),
  callControls: document.getElementById("call-controls"),
  muteBtn: document.getElementById("mute-btn"),
  muteIcon: document.getElementById("mute-icon"),
  muteLabel: document.getElementById("mute-label"),
  hangupBtn: document.getElementById("hangup-btn"),
  wakePill: document.getElementById("wake-pill"),
  icePill: document.getElementById("ice-pill"),
  callThreadLink: document.getElementById("call-thread-link"),

  inboxApprovalsSection: document.getElementById("inbox-approvals-section"),
  approvalsCount: document.getElementById("approvals-count"),
  approvalsList: document.getElementById("approvals-list"),
  sessionsCount: document.getElementById("sessions-count"),
  sessionsError: document.getElementById("sessions-error"),
  sessionsList: document.getElementById("sessions-list"),
  refreshSessionsBtn: document.getElementById("refresh-sessions-btn"),
  feedStatus: document.getElementById("feed-status"),
  eventFeed: document.getElementById("event-feed"),

  threadBackBtn: document.getElementById("thread-back-btn"),
  threadTitle: document.getElementById("thread-title"),
  threadId: document.getElementById("thread-id"),
  threadPhase: document.getElementById("thread-phase"),
  threadWatchBtn: document.getElementById("thread-watch-btn"),
  threadCallBtn: document.getElementById("thread-call-btn"),
  threadApprovals: document.getElementById("thread-approvals"),
  threadMessages: document.getElementById("thread-messages"),
  threadForm: document.getElementById("thread-form"),
  threadError: document.getElementById("thread-error"),
  threadInput: document.getElementById("thread-input"),
  threadSendBtn: document.getElementById("thread-send-btn"),

  remoteAudio: document.getElementById("remote-audio"),
};

let toastTimer = null;
let callTickTimer = null;

function showToast(message, kind = "info") {
  if (!message) return;
  dom.toast.textContent = message;
  dom.toast.dataset.kind = kind;
  dom.toast.hidden = false;
  if (toastTimer) clearTimeout(toastTimer);
  toastTimer = setTimeout(() => {
    dom.toast.hidden = true;
  }, 4200);
}

function escapeHtml(text) {
  return String(text ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function formatClock(ts) {
  const d = new Date(ts);
  return d.toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
}

function formatDuration(startedAt) {
  if (!startedAt) return "00:00";
  const sec = Math.max(0, Math.floor((Date.now() - startedAt) / 1000));
  const m = String(Math.floor(sec / 60)).padStart(2, "0");
  const s = String(sec % 60).padStart(2, "0");
  return `${m}:${s}`;
}

function basename(path) {
  if (!path) return "";
  const parts = String(path).replace(/\/+$/, "").split("/");
  return parts[parts.length - 1] || path;
}

function findSession(sessionId) {
  return state.sessions.find((s) => s.id === sessionId) || null;
}

function sessionLabel(sessionId) {
  if (!sessionId) return "Panos";
  const s = findSession(sessionId);
  if (s?.name) return s.name;
  if (s?.cwd) return basename(s.cwd);
  return `Session ${sessionId.slice(0, 8)}`;
}

function parseRoute() {
  const rawHash = (window.location.hash || "#call").replace(/^#/, "");
  const [pathPart, queryPart = ""] = rawHash.split("?");
  const params = new URLSearchParams(queryPart);
  const view =
    pathPart === "inbox" || pathPart === "thread" || pathPart === "call"
      ? pathPart
      : "call";
  const session = params.get("session") || null;
  const host = params.get("host") || null;
  return { view, session, host };
}

function buildHash(view, session = null, host = null) {
  const params = new URLSearchParams();
  if (session) params.set("session", session);
  if (host) params.set("host", host);
  const qs = params.toString();
  return `#${view}${qs ? `?${qs}` : ""}`;
}

function navigate(view, session = null, host = null) {
  const next = buildHash(view, session, host);
  if (window.location.hash !== next) {
    window.location.hash = next;
  } else {
    applyRoute();
  }
}

function getThread(sessionId) {
  if (!state.threads.has(sessionId)) {
    state.threads.set(sessionId, []);
  }
  return state.threads.get(sessionId);
}

const callController = new CallController({
  audioEl: dom.remoteAudio,
  onState(snapshot) {
    state.call = snapshot;
    renderCall();
    syncCallTimer();
  },
  onLevel(level) {
    dom.app.style.setProperty("--audio-level", level.toFixed(3));
  },
});

state.call = callController.snapshot();

function syncCallTimer() {
  if (callTickTimer) {
    clearInterval(callTickTimer);
    callTickTimer = null;
  }
  if (state.call?.state === "connected" && state.call.startedAt) {
    dom.heroCallTimer.textContent = formatDuration(state.call.startedAt);
    callTickTimer = setInterval(() => {
      if (state.call?.state === "connected") {
        dom.heroCallTimer.textContent = formatDuration(state.call.startedAt);
      }
    }, 500);
  }
}

function renderPushButton() {
  const { state: ps } = state.pushStatus;
  dom.pushBtn.dataset.state = ps;
  if (ps === "enabled") {
    dom.pushBtnLabel.textContent = "Alerts on";
  } else if (ps === "denied") {
    dom.pushBtnLabel.textContent = "Blocked";
  } else if (ps === "ios-install") {
    dom.pushBtnLabel.textContent = "Add to Home";
  } else {
    dom.pushBtnLabel.textContent = "Alerts";
  }
}

function renderSseStatus() {
  dom.sseIndicator.dataset.status = state.sseStatus;
  const label =
    state.sseStatus === "open"
      ? "Live"
      : state.sseStatus === "connecting"
        ? "Connecting…"
        : "Offline";
  dom.sseIndicator.title = `Event stream: ${label}`;
  dom.feedStatus.textContent = label;
}

function callableSessions() {
  const ids = Array.from(state.callable);
  ids.sort((a, b) => {
    const aw = state.watched.has(a) ? 1 : 0;
    const bw = state.watched.has(b) ? 1 : 0;
    if (aw !== bw) return bw - aw;
    return (state.watchedAt.get(b) || 0) - (state.watchedAt.get(a) || 0);
  });
  return ids.map((id) => {
    const s = findSession(id);
    return {
      id,
      host: s ? sessionHost(s) : null,
      label: sessionLabel(id),
      displayHost: s?.host || "",
    };
  });
}

function defaultCallableTarget() {
  const list = callableSessions();
  if (list.length === 0) return null;
  const first = list[0];
  return { session: first.id, host: first.host, label: first.label };
}

function syncIdleCallTarget() {
  if (callController.isActive()) return;
  const current = state.call?.target?.session || null;
  if (current && state.callable.has(current)) return;
  const fallback = defaultCallableTarget();
  if (fallback) {
    callController.setTarget(fallback);
  } else if (current) {
    callController.setTarget({ session: null, host: null, label: "No callable session" });
  }
}

function renderTargetSelect() {
  const list = callableSessions();
  const currentTarget = state.call?.target;
  const activeSession = currentTarget?.session || "";
  if (list.length === 0) {
    dom.callTargetSelect.innerHTML = `<option value="">No callable session</option>`;
    dom.callTargetSelect.value = "";
    dom.callTargetSelect.disabled = true;
    return;
  }
  const options = list.map((item) => {
    const meta = item.displayHost ? ` (${item.displayHost})` : "";
    return `<option value="${escapeHtml(item.id)}">${escapeHtml(item.label)}${escapeHtml(meta)}</option>`;
  });
  if (activeSession && !list.some((item) => item.id === activeSession)) {
    options.push(
      `<option value="${escapeHtml(activeSession)}">${escapeHtml(sessionLabel(activeSession))}</option>`
    );
  }
  dom.callTargetSelect.innerHTML = options.join("");
  dom.callTargetSelect.value = state.callable.has(activeSession) ? activeSession : list[0].id;
  dom.callTargetSelect.disabled = callController.isActive();
}

function renderApprovalBadges() {
  const count = state.approvals.size + state.questions.size;
  dom.tabInboxBadge.textContent = String(count);
  dom.tabInboxBadge.hidden = count === 0;

  dom.callApprovalBanner.hidden = count === 0;
  if (count > 0) {
    if (state.approvals.size > 0) {
      const first = state.approvals.values().next().value;
      dom.callApprovalText.textContent =
        count === 1
          ? `Approval waiting · ${first.tool}`
          : `${count} items waiting`;
    } else {
      dom.callApprovalText.textContent =
        count === 1 ? "Question waiting" : `${count} questions waiting`;
    }
  }
}

function renderCall() {
  const c = state.call;
  dom.app.dataset.callState = c.state;
  dom.tabCallLive.hidden = !callController.isActive();
  renderTargetSelect();

  if (c.notice) {
    dom.callNoticeText.textContent = c.notice;
    dom.callNotice.dataset.kind = c.noticeKind;
    dom.callNotice.hidden = false;
  } else {
    dom.callNotice.hidden = true;
  }

  const targetSession = c.target.session;
  const targetCallable = Boolean(targetSession && state.callable.has(targetSession));
  const label = targetSession ? sessionLabel(targetSession) : "No callable session";
  dom.callTitle.textContent = label;

  if (c.state === "idle") {
    dom.heroCallIcon.innerHTML = ICON_PHONE;
    dom.heroCallLabel.textContent = "Call";
    dom.heroCallTimer.hidden = true;
    dom.heroCallBtn.disabled = !targetCallable;
    dom.heroCallBtn.setAttribute(
      "aria-label",
      targetCallable ? `Call ${label}` : "No callable session"
    );
    if (targetCallable) {
      dom.callSubtitle.textContent = `Voice line · ${targetSession}`;
    } else if (state.watched.size > 0) {
      dom.callSubtitle.textContent =
        "Watched session is uncallable. Type /attach pair in that terminal to reconnect.";
    } else {
      dom.callSubtitle.textContent =
        "No callable session. Type /attach pair in a PanCode terminal and watch it in Inbox.";
    }
    dom.callControls.hidden = true;
  } else if (c.state === "connecting") {
    dom.heroCallIcon.innerHTML = ICON_WAVE;
    dom.heroCallLabel.textContent = "Connecting";
    dom.heroCallTimer.hidden = true;
    dom.heroCallBtn.disabled = false;
    dom.heroCallBtn.setAttribute("aria-label", "Cancel call");
    dom.callSubtitle.textContent = "Negotiating WebRTC audio…";
    dom.callControls.hidden = false;
  } else {
    dom.heroCallIcon.innerHTML = ICON_WAVE;
    dom.heroCallLabel.textContent = c.muted ? "Muted" : "Live";
    dom.heroCallTimer.textContent = formatDuration(c.startedAt);
    dom.heroCallTimer.hidden = false;
    dom.heroCallBtn.disabled = false;
    dom.heroCallBtn.setAttribute("aria-label", "Hang up call");
    dom.callSubtitle.textContent = c.muted
      ? "Microphone muted · Panos still speaking"
      : "Listening · tap button or Hang up to end";
    dom.callControls.hidden = false;
  }

  dom.muteBtn.setAttribute("aria-pressed", String(c.muted));
  dom.muteIcon.innerHTML = c.muted ? ICON_MIC_OFF : ICON_MIC;
  dom.muteLabel.textContent = c.muted ? "Unmute" : "Mute";

  dom.wakePill.hidden = !c.wakeLocked;
  dom.icePill.hidden = !callController.isActive();
  if (callController.isActive()) {
    dom.icePill.textContent = `ICE ${c.iceState}`;
  }

  dom.callThreadLink.hidden = !targetSession;
}

function questionCardHtml(qEvent) {
  const busy = state.replying.has(qEvent.request_id);
  const questions = Array.isArray(qEvent.questions) ? qEvent.questions : [];
  const single = questions.length === 1;

  if (single && questions[0]) {
    const q = questions[0];
    const opts = Array.isArray(q.options) ? q.options : [];
    const optButtons =
      opts.length > 0 && !q.multi_select
        ? `<div class="approval-actions">${opts
            .map(
              (o) => `<button
                type="button"
                class="action-btn"
                data-reply-option="${escapeHtml(o.label)}"
                data-question-id="${escapeHtml(qEvent.request_id)}"
                ${busy ? "disabled" : ""}
              >${escapeHtml(o.label)}</button>`
            )
            .join("")}</div>`
        : "";
    const freeForm =
      q.allow_free_text !== false || (q.multi_select && opts.length > 0)
        ? `
          <form class="composer-row" data-question-form="${escapeHtml(qEvent.request_id)}">
            ${
              q.multi_select && opts.length > 0
                ? `<select class="target-select" name="opt_0" multiple aria-label="Select options" ${busy ? "disabled" : ""}>${opts
                    .map((o) => `<option value="${escapeHtml(o.label)}">${escapeHtml(o.label)}</option>`)
                    .join("")}</select>`
                : ""
            }
            ${
              q.allow_free_text !== false
                ? `<input
                    type="text"
                    class="composer-input"
                    name="text_0"
                    placeholder="Type a reply…"
                    aria-label="Reply to question"
                    ${busy ? "disabled" : ""}
                  />`
                : ""
            }
            <button type="submit" class="btn-approve" ${busy ? "disabled" : ""}>Reply</button>
          </form>
        `
        : "";
    return `
      <article class="card approval-card" data-question-id="${escapeHtml(qEvent.request_id)}">
        <div class="approval-top">
          <span class="tool-badge">Question</span>
          <span class="tier-pill tier-pill-voice">Voice or text</span>
        </div>
        <p class="approval-reason">${escapeHtml(q.question || "Question")}</p>
        ${optButtons}
        <div class="approval-meta">
          <span>${escapeHtml(sessionLabel(qEvent.session))}</span>
        </div>
        ${freeForm}
      </article>
    `;
  }

  const fields = questions
    .map((q, idx) => {
      const opts = Array.isArray(q.options) ? q.options : [];
      const selectEl =
        opts.length > 0
          ? `<select class="target-select" name="opt_${idx}" ${q.multi_select ? "multiple" : ""} aria-label="Options for question ${idx + 1}" ${busy ? "disabled" : ""}>
              ${q.multi_select ? "" : `<option value="">Choose option…</option>`}
              ${opts.map((o) => `<option value="${escapeHtml(o.label)}">${escapeHtml(o.label)}</option>`).join("")}
            </select>`
          : "";
      const inputEl =
        q.allow_free_text !== false
          ? `<input
              type="text"
              class="composer-input"
              name="text_${idx}"
              placeholder="Answer ${idx + 1}…"
              aria-label="Answer for question ${idx + 1}"
              ${busy ? "disabled" : ""}
            />`
          : "";
      return `
        <p class="approval-reason">${idx + 1}. ${escapeHtml(q.question || "Question")}</p>
        ${selectEl}
        ${inputEl}
      `;
    })
    .join("");

  return `
    <article class="card approval-card" data-question-id="${escapeHtml(qEvent.request_id)}">
      <div class="approval-top">
        <span class="tool-badge">Questions (${questions.length})</span>
        <span class="tier-pill tier-pill-voice">Voice or text</span>
      </div>
      <form class="stack" data-question-form="${escapeHtml(qEvent.request_id)}">
        ${fields}
        <div class="approval-meta">
          <span>${escapeHtml(sessionLabel(qEvent.session))}</span>
        </div>
        <div class="approval-actions">
          <button type="submit" class="btn-approve" ${busy ? "disabled" : ""}>Send all answers</button>
        </div>
      </form>
    </article>
  `;
}

function approvalCardHtml(a) {
  const busy = state.deciding.has(a.request_id);
  const tierClass = a.voice_approvable ? "tier-pill-voice" : "tier-pill-tap";
  const tierLabel = a.voice_approvable ? "Voice ok" : "Tap only";
  const consequences =
    a.consequence?.length > 0
      ? `<ul class="consequence-list">${a.consequence
          .map((c) => `<li>${escapeHtml(c)}</li>`)
          .join("")}</ul>`
      : "";

  return `
    <article class="card approval-card" data-request-id="${escapeHtml(a.request_id)}">
      <div class="approval-top">
        <span class="tool-badge">${escapeHtml(a.tool)}</span>
        <span class="tier-pill ${tierClass}">${tierLabel}</span>
      </div>
      <p class="approval-reason">${escapeHtml(a.reason || "Action requires approval.")}</p>
      ${consequences}
      <div class="approval-meta">
        <span>${escapeHtml(sessionLabel(a.session))}</span>
        ${a.action_class ? `<span>· ${escapeHtml(a.action_class)}</span>` : ""}
      </div>
      <div class="approval-actions">
        <button
          type="button"
          class="btn-deny"
          data-decide="deny"
          data-request-id="${escapeHtml(a.request_id)}"
          ${busy ? "disabled" : ""}
        >Deny</button>
        <button
          type="button"
          class="btn-approve"
          data-decide="approve"
          data-request-id="${escapeHtml(a.request_id)}"
          ${busy ? "disabled" : ""}
        >Approve</button>
      </div>
    </article>
  `;
}

function renderInbox() {
  const approvals = Array.from(state.approvals.values());
  const questions = Array.from(state.questions.values());
  const pendingCount = approvals.length + questions.length;
  dom.inboxApprovalsSection.hidden = pendingCount === 0;
  dom.approvalsCount.textContent = String(pendingCount);
  dom.approvalsList.innerHTML = [
    ...approvals.map(approvalCardHtml),
    ...questions.map(questionCardHtml),
  ].join("");

  dom.sessionsCount.textContent = String(state.sessions.length);
  if (state.sessionsError) {
    dom.sessionsError.textContent = state.sessionsError;
    dom.sessionsError.hidden = false;
  } else {
    dom.sessionsError.hidden = true;
  }

  if (state.sessions.length === 0) {
    dom.sessionsList.innerHTML = `
      <div class="empty-card">
        <span>No live PanCode sessions reported. Run /attach pair in a PanCode terminal to make a session callable.</span>
      </div>
    `;
  } else {
    dom.sessionsList.innerHTML = state.sessions
      .map((s) => {
        const title = s.name || basename(s.cwd) || s.id;
        const phase = state.phases.get(s.id) || s.activity?.state || "";
        const isWatched = state.watched.has(s.id) || Boolean(s.watched);
        const isCallable = state.callable.has(s.id) || Boolean(s.callable);
        const isClosedWatched = isWatched && !isCallable;
        const isBusy = state.watchBusy.has(s.id);
        const watchErr = state.watchErrors.get(s.id);
        const host = sessionHost(s);
        const hostAttr = host ? ` data-host="${escapeHtml(host)}"` : "";
        const statusPill = isClosedWatched
          ? `<span class="tier-pill tier-pill-tap">Uncallable</span>`
          : phase
            ? `<span class="phase-pill" data-phase="${escapeHtml(phase)}">${escapeHtml(phase)}</span>`
            : "";
        return `
          <article class="card">
            <div class="session-head">
              <div style="min-width:0">
                <div class="session-title">${escapeHtml(title)}</div>
                ${s.cwd ? `<div class="session-cwd" title="${escapeHtml(s.cwd)}">${escapeHtml(s.cwd)}</div>` : ""}
              </div>
              ${statusPill}
            </div>
            <div class="session-meta">
              <span>${escapeHtml(s.id)}</span>
              ${s.host ? `<span>· ${escapeHtml(s.host)}</span>` : ""}
              ${s.model ? `<span>· ${escapeHtml(s.model)}</span>` : ""}
            </div>
            ${
              isClosedWatched
                ? `<div class="inline-error">Line closed. Type /attach pair in that terminal to reconnect.</div>`
                : ""
            }
            ${watchErr ? `<div class="inline-error">${escapeHtml(watchErr)}</div>` : ""}
            <div class="session-actions">
              <button
                type="button"
                class="action-btn ${isCallable ? "action-btn-watching" : ""}"
                data-watch-session="${escapeHtml(s.id)}"${hostAttr}
                ${isBusy ? "disabled" : ""}
              >${isBusy ? "…" : isCallable ? "Watching" : isClosedWatched ? "Reconnect" : "Watch"}</button>
              <button
                type="button"
                class="action-btn"
                data-reply-session="${escapeHtml(s.id)}"${hostAttr}
              >Reply</button>
              <button
                type="button"
                class="action-btn action-btn-call"
                data-call-session="${escapeHtml(s.id)}"${hostAttr}
                ${isClosedWatched ? "disabled" : ""}
              >Call</button>
            </div>
          </article>
        `;
      })
      .join("");
  }

  if (state.feed.length === 0) {
    dom.eventFeed.innerHTML = `<div class="empty-card">Watch a session to stream Panos updates and approvals here.</div>`;
  } else {
    dom.eventFeed.innerHTML = state.feed
      .map((ev) => {
        let summary = "";
        if (ev.type === "said") {
          summary = ev.text;
        } else if (ev.type === "phase") {
          summary = `Phase → ${ev.phase}`;
        } else if (ev.type === "approval") {
          summary = `${ev.tool}: ${ev.reason}`;
        } else if (ev.type === "approval_closed") {
          summary = `Approval ${ev.status}`;
        } else if (ev.type === "question") {
          summary = ev.questions?.[0]?.question || "Question opened";
        } else if (ev.type === "question_closed") {
          summary = `Question ${ev.status}`;
        } else if (ev.type === "run_event") {
          summary = ev.summary || ev.kind;
        } else if (ev.type === "watched") {
          summary = `Connected as ${ev.role || "pair"}`;
        } else if (ev.type === "manifest") {
          summary = `Role updated: ${ev.role || ""}`;
        } else if (ev.type === "closed") {
          summary = `Line closed: ${ev.reason}`;
        }
        return `
          <button
            type="button"
            class="feed-item"
            data-feed-session="${escapeHtml(ev.session || "")}"
          >
            <span class="feed-item-top">
              <span class="feed-tag" data-type="${escapeHtml(ev.type)}">${escapeHtml(ev.type.replace("_", " "))}</span>
              <span>${escapeHtml(ev.session ? sessionLabel(ev.session) : "")} · ${formatClock(ev.ts)}</span>
            </span>
            <span class="feed-text">${escapeHtml(summary)}</span>
          </button>
        `;
      })
      .join("");
  }
}

function renderThread() {
  const sid = state.route.session;
  if (!sid) return;

  dom.threadTitle.textContent = sessionLabel(sid);
  dom.threadId.textContent = sid;

  const phase = state.phases.get(sid) || findSession(sid)?.activity?.state || "";
  dom.threadPhase.textContent = phase;
  dom.threadPhase.dataset.phase = phase;
  dom.threadPhase.hidden = !phase;

  const isCallable = state.callable.has(sid);
  const isClosedWatched = state.watched.has(sid) && !isCallable;
  dom.threadWatchBtn.textContent = state.watchBusy.has(sid)
    ? "…"
    : isCallable
      ? "Watching"
      : isClosedWatched
        ? "Reconnect"
        : "Watch";
  dom.threadWatchBtn.dataset.active = String(isCallable);
  dom.threadWatchBtn.disabled = state.watchBusy.has(sid);
  dom.threadCallBtn.disabled = isClosedWatched;

  const sessionApprovals = Array.from(state.approvals.values()).filter(
    (a) => a.session === sid
  );
  const sessionQuestions = Array.from(state.questions.values()).filter(
    (q) => q.session === sid
  );
  dom.threadApprovals.hidden = sessionApprovals.length === 0 && sessionQuestions.length === 0;
  dom.threadApprovals.innerHTML = [
    ...sessionApprovals.map(approvalCardHtml),
    ...sessionQuestions.map(questionCardHtml),
  ].join("");

  const messages = getThread(sid);
  if (messages.length === 0) {
    dom.threadMessages.innerHTML = `
      <div class="empty-card">
        No messages yet. Say something to Panos or tap Watch to stream this session.
      </div>
    `;
  } else {
    dom.threadMessages.innerHTML = messages
      .map((m) => {
        if (m.role === "system") {
          return `<div class="msg-system">${escapeHtml(m.text)}</div>`;
        }
        const cls =
          m.role === "user" ? "msg msg-user" : m.kind === "note" ? "msg msg-note" : "msg msg-panos";
        const sender = m.role === "user" ? "You" : m.kind === "note" ? "Panos · note" : "Panos";
        return `<div class="${cls}"><span class="msg-body">${escapeHtml(m.text)}</span><span class="msg-meta">${sender} · ${formatClock(m.ts)}</span></div>`;
      })
      .join("");
    dom.threadMessages.scrollTop = dom.threadMessages.scrollHeight;
  }
}

function applyRoute() {
  const route = parseRoute();
  if (route.view === "thread" && !route.session) {
    navigate("inbox");
    return;
  }
  state.route = route;

  dom.viewCall.hidden = route.view !== "call";
  dom.viewInbox.hidden = route.view !== "inbox";
  dom.viewThread.hidden = route.view !== "thread";
  dom.tabbar.hidden = route.view === "thread";

  dom.tabCall.setAttribute("aria-current", route.view === "call" ? "page" : "false");
  dom.tabInbox.setAttribute("aria-current", route.view === "inbox" ? "page" : "false");

  if (route.view === "call" && !callController.isActive()) {
    if (route.session) {
      const s = findSession(route.session);
      const host = route.host || (s ? sessionHost(s) : null);
      callController.setTarget({
        session: route.session,
        host,
        label: sessionLabel(route.session),
      });
    } else {
      const fallback = defaultCallableTarget();
      callController.setTarget(
        fallback || { session: null, host: null, label: "No callable session" }
      );
    }
  }

  if (route.view === "inbox") {
    renderInbox();
    refreshSessions();
  } else if (route.view === "thread") {
    dom.threadError.hidden = true;
    renderThread();
    if (!state.callable.has(route.session)) {
      const s = findSession(route.session);
      handleWatch(route.session, route.host || (s ? sessionHost(s) : null), { silent: true });
    }
  } else {
    renderCall();
  }
}

function handleEvent(ev) {
  if (ev.session && ev.type !== "closed") {
    state.watched.add(ev.session);
    state.callable.add(ev.session);
    state.closeReasons.delete(ev.session);
    state.watchErrors.delete(ev.session);
    if (!state.watchedAt.has(ev.session)) {
      state.watchedAt.set(ev.session, Date.now() / 1000);
    }
  }

  const isReplayedApproval =
    ev.type === "approval" && ev.request_id && state.approvals.has(ev.request_id);
  const isReplayedQuestion =
    ev.type === "question" && ev.request_id && state.questions.has(ev.request_id);
  if (!isReplayedApproval && !isReplayedQuestion) {
    state.feed.unshift(ev);
    if (state.feed.length > MAX_FEED_ITEMS) {
      state.feed.length = MAX_FEED_ITEMS;
    }
  }

  if (ev.type === "said" && ev.session) {
    getThread(ev.session).push({
      role: "panos",
      kind: ev.kind,
      text: ev.text,
      ts: ev.ts,
    });
  } else if (ev.type === "phase" && ev.session) {
    state.phases.set(ev.session, ev.phase);
  } else if (ev.type === "approval" && ev.request_id) {
    state.approvals.set(ev.request_id, ev);
  } else if (ev.type === "approval_closed" && ev.request_id) {
    state.approvals.delete(ev.request_id);
    state.deciding.delete(ev.request_id);
  } else if (ev.type === "question" && ev.request_id) {
    state.questions.set(ev.request_id, ev);
  } else if (ev.type === "question_closed" && ev.request_id) {
    state.questions.delete(ev.request_id);
    state.replying.delete(ev.request_id);
  } else if (ev.type === "watched" && ev.session) {
    state.watched.add(ev.session);
    state.callable.add(ev.session);
    if (typeof ev.watched_at === "number") {
      state.watchedAt.set(ev.session, ev.watched_at);
    }
    state.closeReasons.delete(ev.session);
  } else if (ev.type === "closed" && ev.session) {
    state.watched.add(ev.session);
    state.callable.delete(ev.session);
    state.closeReasons.set(ev.session, ev.reason);
    state.phases.delete(ev.session);
    getThread(ev.session).push({
      role: "system",
      text: `Line closed: ${ev.reason}. Type /attach pair in that terminal to reconnect.`,
      ts: ev.ts,
    });
  }

  syncIdleCallTarget();
  renderApprovalBadges();
  if (state.route.view === "call") renderCall();
  if (state.route.view === "inbox") renderInbox();
  if (state.route.view === "thread" && ev.session === state.route.session) renderThread();
}

async function refreshSessions() {
  try {
    const sessions = await listSessions();
    state.sessions = sessions;
    state.sessionsError = "";
    const nextWatched = new Set();
    const nextCallable = new Set();
    for (const s of sessions) {
      if (s.watched) {
        nextWatched.add(s.id);
        if (typeof s.watched_at === "number") {
          state.watchedAt.set(s.id, s.watched_at);
        }
        if (s.close_reason) {
          state.closeReasons.set(s.id, s.close_reason);
        } else {
          state.closeReasons.delete(s.id);
        }
      }
      if (s.callable) {
        nextCallable.add(s.id);
      }
    }
    state.watched = nextWatched;
    state.callable = nextCallable;
  } catch (err) {
    state.sessionsError = err?.message || "Could not load sessions.";
  }
  syncIdleCallTarget();
  renderCall();
  if (state.route.view === "inbox") renderInbox();
  if (state.route.view === "thread") renderThread();
}

async function handleWatch(sessionId, host = null, { silent = false } = {}) {
  if (!sessionId || state.watchBusy.has(sessionId)) return false;
  state.watchBusy.add(sessionId);
  state.watchErrors.delete(sessionId);
  if (state.route.view === "inbox") renderInbox();
  if (state.route.view === "thread") renderThread();

  let ok = false;
  try {
    await watchSession(sessionId, host);
    state.watched.add(sessionId);
    state.callable.add(sessionId);
    state.watchedAt.set(sessionId, Date.now() / 1000);
    state.closeReasons.delete(sessionId);
    ok = true;
    if (!silent) showToast(`Watching ${sessionLabel(sessionId)}`, "ok");
  } catch (err) {
    const msg = err?.message || "Watch failed.";
    state.watchErrors.set(sessionId, msg);
    if (!silent) showToast(msg, "error");
  } finally {
    state.watchBusy.delete(sessionId);
    syncIdleCallTarget();
    renderCall();
    if (state.route.view === "inbox") renderInbox();
    if (state.route.view === "thread") renderThread();
  }
  return ok;
}

async function handleReplyQuestion(requestId, answers) {
  if (!requestId || state.replying.has(requestId)) return;
  state.replying.add(requestId);
  if (state.route.view === "inbox") renderInbox();
  if (state.route.view === "thread") renderThread();

  try {
    await replyQuestion(requestId, answers);
    state.questions.delete(requestId);
    showToast("Reply sent.", "ok");
  } catch (err) {
    showToast(err?.message || "Could not submit reply.", "error");
  } finally {
    state.replying.delete(requestId);
    renderApprovalBadges();
    if (state.route.view === "inbox") renderInbox();
    if (state.route.view === "thread") renderThread();
  }
}

async function handleDecide(requestId, allow) {
  if (!requestId || state.deciding.has(requestId)) return;
  state.deciding.add(requestId);
  if (state.route.view === "inbox") renderInbox();
  if (state.route.view === "thread") renderThread();

  try {
    await decideApproval(requestId, allow);
    state.approvals.delete(requestId);
    showToast(allow ? "Approved." : "Denied.", "ok");
  } catch (err) {
    showToast(err?.message || "Could not submit decision.", "error");
  } finally {
    state.deciding.delete(requestId);
    renderApprovalBadges();
    if (state.route.view === "inbox") renderInbox();
    if (state.route.view === "thread") renderThread();
  }
}

async function handleSendThread(event) {
  event.preventDefault();
  const sid = state.route.session;
  const text = dom.threadInput.value.trim();
  if (!sid || !text) return;

  dom.threadSendBtn.disabled = true;
  dom.threadError.hidden = true;

  const thread = getThread(sid);
  const entry = { role: "user", text, ts: Date.now() };
  thread.push(entry);
  dom.threadInput.value = "";
  dom.threadInput.style.height = "auto";
  renderThread();

  try {
    const s = findSession(sid);
    await sayToSession(sid, text, state.route.host || (s ? sessionHost(s) : null));
  } catch (err) {
    const idx = thread.indexOf(entry);
    if (idx !== -1) thread.splice(idx, 1);
    dom.threadInput.value = text;
    dom.threadError.textContent = err?.message || "Message refused.";
    dom.threadError.hidden = false;
    renderThread();
  } finally {
    dom.threadSendBtn.disabled = false;
  }
}

// Event wiring
dom.heroCallBtn.addEventListener("click", () => {
  if (callController.isActive()) {
    callController.hangup();
    return;
  }
  const sid = dom.callTargetSelect.value || state.call?.target?.session || null;
  if (!sid || !state.callable.has(sid)) return;
  const s = findSession(sid);
  const host = sid === state.route.session ? state.route.host || sessionHost(s) : sessionHost(s);
  // Start synchronously inside tap for iOS AudioContext + getUserMedia.
  callController.start({
    session: sid,
    host,
    label: sessionLabel(sid),
  });
});

dom.muteBtn.addEventListener("click", () => callController.toggleMute());
dom.hangupBtn.addEventListener("click", () => callController.hangup());
dom.callNoticeClose.addEventListener("click", () => callController.clearNotice());
dom.callApprovalBanner.addEventListener("click", () => navigate("inbox"));

dom.callTargetSelect.addEventListener("change", () => {
  if (callController.isActive()) return;
  const sid = dom.callTargetSelect.value || null;
  if (!sid) return;
  const s = findSession(sid);
  const host = sessionHost(s);
  callController.setTarget({
    session: sid,
    host,
    label: sessionLabel(sid),
  });
  navigate("call", sid, host);
});

dom.callThreadLink.addEventListener("click", () => {
  const t = state.call?.target;
  if (t?.session) navigate("thread", t.session, t.host);
});

dom.refreshSessionsBtn.addEventListener("click", () => refreshSessions());

dom.pushBtn.addEventListener("click", async () => {
  try {
    state.pushStatus = await enablePush();
    renderPushButton();
    showToast("Push alerts enabled.", "ok");
  } catch (err) {
    state.pushStatus = await getPushStatus();
    renderPushButton();
    showToast(err?.message || "Could not enable push alerts.", "error");
  }
});

// Delegated clicks for Inbox & Thread approval/question cards and session actions
document.addEventListener("click", (event) => {
  const btn = event.target.closest("button");
  if (!btn) return;

  if (btn.dataset.decide && btn.dataset.requestId) {
    handleDecide(btn.dataset.requestId, btn.dataset.decide === "approve");
    return;
  }
  if (btn.dataset.replyOption && btn.dataset.questionId) {
    handleReplyQuestion(btn.dataset.questionId, [{ options: [btn.dataset.replyOption], text: "" }]);
    return;
  }
  if (btn.dataset.watchSession) {
    handleWatch(btn.dataset.watchSession, btn.dataset.host || null);
    return;
  }
  if (btn.dataset.replySession) {
    navigate("thread", btn.dataset.replySession, btn.dataset.host || null);
    return;
  }
  if (btn.dataset.callSession) {
    const sid = btn.dataset.callSession;
    const host = btn.dataset.host || null;
    if (state.callable.has(sid)) {
      navigate("call", sid, host);
    } else {
      handleWatch(sid, host).then((ok) => {
        if (ok) navigate("call", sid, host);
      });
    }
    return;
  }
  if (btn.dataset.feedSession) {
    const sid = btn.dataset.feedSession;
    const s = findSession(sid);
    navigate("thread", sid, s ? sessionHost(s) : null);
  }
});

document.addEventListener("submit", (event) => {
  const form = event.target.closest("form[data-question-form]");
  if (!form) return;
  event.preventDefault();
  const qid = form.dataset.questionForm;
  const qEvent = state.questions.get(qid);
  if (!qid || !qEvent) return;
  const questions = Array.isArray(qEvent.questions) ? qEvent.questions : [];
  const answers = questions.map((q, idx) => {
    const sel = form.querySelector(`select[name="opt_${idx}"]`);
    const inp = form.querySelector(`input[name="text_${idx}"]`);
    const options = sel
      ? Array.from(sel.selectedOptions)
          .map((o) => o.value)
          .filter(Boolean)
      : [];
    const text = inp?.value?.trim() || "";
    return { options, text };
  });
  if (answers.some((a) => a.options.length === 0 && !a.text)) {
    showToast("Answer every question before sending.", "error");
    return;
  }
  handleReplyQuestion(qid, answers);
});

dom.threadBackBtn.addEventListener("click", () => navigate("inbox"));
dom.threadWatchBtn.addEventListener("click", () => {
  const sid = state.route.session;
  const s = findSession(sid);
  handleWatch(sid, state.route.host || (s ? sessionHost(s) : null));
});
dom.threadCallBtn.addEventListener("click", () => {
  const sid = state.route.session;
  const s = findSession(sid);
  navigate("call", sid, state.route.host || (s ? sessionHost(s) : null));
});

dom.threadForm.addEventListener("submit", handleSendThread);
dom.threadInput.addEventListener("input", () => {
  dom.threadInput.style.height = "auto";
  dom.threadInput.style.height = `${Math.min(dom.threadInput.scrollHeight, 120)}px`;
});
dom.threadInput.addEventListener("keydown", (event) => {
  if (event.key === "Enter" && !event.shiftKey) {
    event.preventDefault();
    dom.threadForm.requestSubmit();
  }
});

window.addEventListener("hashchange", applyRoute);

if ("serviceWorker" in navigator) {
  navigator.serviceWorker.addEventListener("message", (event) => {
    const msg = event.data;
    if (!msg) return;
    if (msg.type === "navigate" && msg.hash) {
      window.location.hash = msg.hash;
    } else if (msg.type === "approval_decided" && msg.request_id) {
      state.approvals.delete(msg.request_id);
      renderApprovalBadges();
      if (state.route.view === "inbox") renderInbox();
      if (state.route.view === "thread") renderThread();
    }
  });
}

// Boot
async function boot() {
  registerServiceWorker();
  state.pushStatus = await getPushStatus();
  renderPushButton();
  renderSseStatus();
  renderApprovalBadges();
  applyRoute();
  refreshSessions();
  renderStartSession(document.getElementById("start-session"), async (target) => {
    await refreshSessions();
    if (await handleWatch(target.session_id)) navigate("thread", target.session_id);
  });

  connectEvents({
    onEvent: handleEvent,
    onStatus(status) {
      state.sseStatus = status;
      renderSseStatus();
    },
  });

  setInterval(() => {
    if (document.visibilityState === "visible") {
      refreshSessions();
    }
  }, SESSION_POLL_MS);
}

boot();
