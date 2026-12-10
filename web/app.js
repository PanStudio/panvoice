import {
  connectEvents,
  decideApproval,
  listSessions,
  sayToSession,
  sessionHost,
  watchSession,
} from "./api.js";
import { CallController } from "./call.js";
import { enablePush, getPushStatus, registerServiceWorker } from "./push.js";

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
  watchBusy: new Set(),
  watchErrors: new Map(),
  phases: new Map(),
  approvals: new Map(),
  deciding: new Set(),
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

function renderTargetSelect() {
  const currentTarget = state.call?.target;
  const activeSession = currentTarget?.session || "";
  const options = [
    `<option value="">Panos · Direct (no session)</option>`,
    ...state.sessions.map((s) => {
      const title = s.name || basename(s.cwd) || s.id;
      const meta = s.host ? ` (${s.host})` : "";
      return `<option value="${escapeHtml(s.id)}">${escapeHtml(title)}${escapeHtml(meta)}</option>`;
    }),
  ];
  if (activeSession && !state.sessions.some((s) => s.id === activeSession)) {
    options.push(
      `<option value="${escapeHtml(activeSession)}">Session ${escapeHtml(activeSession)}</option>`
    );
  }
  dom.callTargetSelect.innerHTML = options.join("");
  dom.callTargetSelect.value = activeSession;
  dom.callTargetSelect.disabled = callController.isActive();
}

function renderApprovalBadges() {
  const count = state.approvals.size;
  dom.tabInboxBadge.textContent = String(count);
  dom.tabInboxBadge.hidden = count === 0;

  dom.callApprovalBanner.hidden = count === 0;
  if (count > 0) {
    const first = state.approvals.values().next().value;
    dom.callApprovalText.textContent =
      count === 1
        ? `Approval waiting · ${first.tool}`
        : `${count} approvals waiting`;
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

  const label = c.target.session ? sessionLabel(c.target.session) : "Panos";
  dom.callTitle.textContent = label;

  if (c.state === "idle") {
    dom.heroCallIcon.innerHTML = ICON_PHONE;
    dom.heroCallLabel.textContent = "Call";
    dom.heroCallTimer.hidden = true;
    dom.heroCallBtn.setAttribute("aria-label", `Call ${label}`);
    dom.callSubtitle.textContent = c.target.session
      ? `Voice line · ${c.target.session}`
      : "Direct voice line · local";
    dom.callControls.hidden = true;
  } else if (c.state === "connecting") {
    dom.heroCallIcon.innerHTML = ICON_WAVE;
    dom.heroCallLabel.textContent = "Connecting";
    dom.heroCallTimer.hidden = true;
    dom.heroCallBtn.setAttribute("aria-label", "Cancel call");
    dom.callSubtitle.textContent = "Negotiating WebRTC audio…";
    dom.callControls.hidden = false;
  } else {
    dom.heroCallIcon.innerHTML = ICON_WAVE;
    dom.heroCallLabel.textContent = c.muted ? "Muted" : "Live";
    dom.heroCallTimer.textContent = formatDuration(c.startedAt);
    dom.heroCallTimer.hidden = false;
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

  dom.callThreadLink.hidden = !c.target.session;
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
  dom.inboxApprovalsSection.hidden = approvals.length === 0;
  dom.approvalsCount.textContent = String(approvals.length);
  dom.approvalsList.innerHTML = approvals.map(approvalCardHtml).join("");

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
        <span>No live PanCode sessions reported.</span>
        <button type="button" class="accent-chip-btn" data-call-direct="true">
          Call Panos directly
        </button>
      </div>
    `;
  } else {
    dom.sessionsList.innerHTML = state.sessions
      .map((s) => {
        const title = s.name || basename(s.cwd) || s.id;
        const phase = state.phases.get(s.id) || s.activity?.state || "";
        const isWatched = state.watched.has(s.id) || Boolean(s.watched);
        const isBusy = state.watchBusy.has(s.id);
        const watchErr = state.watchErrors.get(s.id);
        const host = sessionHost(s);
        const hostAttr = host ? ` data-host="${escapeHtml(host)}"` : "";
        return `
          <article class="card">
            <div class="session-head">
              <div style="min-width:0">
                <div class="session-title">${escapeHtml(title)}</div>
                ${s.cwd ? `<div class="session-cwd" title="${escapeHtml(s.cwd)}">${escapeHtml(s.cwd)}</div>` : ""}
              </div>
              ${phase ? `<span class="phase-pill" data-phase="${escapeHtml(phase)}">${escapeHtml(phase)}</span>` : ""}
            </div>
            <div class="session-meta">
              <span>${escapeHtml(s.id)}</span>
              ${s.host ? `<span>· ${escapeHtml(s.host)}</span>` : ""}
              ${s.model ? `<span>· ${escapeHtml(s.model)}</span>` : ""}
            </div>
            ${watchErr ? `<div class="inline-error">${escapeHtml(watchErr)}</div>` : ""}
            <div class="session-actions">
              <button
                type="button"
                class="action-btn ${isWatched ? "action-btn-watching" : ""}"
                data-watch-session="${escapeHtml(s.id)}"${hostAttr}
                ${isBusy ? "disabled" : ""}
              >${isBusy ? "…" : isWatched ? "Watching" : "Watch"}</button>
              <button
                type="button"
                class="action-btn"
                data-reply-session="${escapeHtml(s.id)}"${hostAttr}
              >Reply</button>
              <button
                type="button"
                class="action-btn action-btn-call"
                data-call-session="${escapeHtml(s.id)}"${hostAttr}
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

  const isWatched = state.watched.has(sid);
  dom.threadWatchBtn.textContent = state.watchBusy.has(sid)
    ? "…"
    : isWatched
      ? "Watching"
      : "Watch";
  dom.threadWatchBtn.dataset.active = String(isWatched);
  dom.threadWatchBtn.disabled = state.watchBusy.has(sid);

  const sessionApprovals = Array.from(state.approvals.values()).filter(
    (a) => a.session === sid
  );
  dom.threadApprovals.hidden = sessionApprovals.length === 0;
  dom.threadApprovals.innerHTML = sessionApprovals.map(approvalCardHtml).join("");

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
    const s = route.session ? findSession(route.session) : null;
    const host = route.host || (s ? sessionHost(s) : null);
    callController.setTarget({
      session: route.session,
      host,
      label: route.session ? sessionLabel(route.session) : "Panos",
    });
  }

  if (route.view === "inbox") {
    renderInbox();
    refreshSessions();
  } else if (route.view === "thread") {
    dom.threadError.hidden = true;
    renderThread();
    if (!state.watched.has(route.session)) {
      const s = findSession(route.session);
      handleWatch(route.session, route.host || (s ? sessionHost(s) : null), { silent: true });
    }
  } else {
    renderCall();
  }
}

function handleEvent(ev) {
  if (ev.session) {
    state.watched.add(ev.session);
    state.watchErrors.delete(ev.session);
  }

  const isReplayedApproval = ev.type === "approval" && ev.request_id && state.approvals.has(ev.request_id);
  if (!isReplayedApproval) {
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
  } else if (ev.type === "closed" && ev.session) {
    state.watched.delete(ev.session);
    state.phases.delete(ev.session);
    getThread(ev.session).push({
      role: "system",
      text: `Line closed: ${ev.reason}`,
      ts: ev.ts,
    });
  }

  renderApprovalBadges();
  if (state.route.view === "inbox") renderInbox();
  if (state.route.view === "thread" && ev.session === state.route.session) renderThread();
}

async function refreshSessions() {
  try {
    const sessions = await listSessions();
    state.sessions = sessions;
    state.sessionsError = "";
    for (const s of sessions) {
      if (s.watched) state.watched.add(s.id);
    }
  } catch (err) {
    state.sessionsError = err?.message || "Could not load sessions.";
  }
  renderTargetSelect();
  if (state.route.view === "inbox") renderInbox();
  if (state.route.view === "thread") renderThread();
}

async function handleWatch(sessionId, host = null, { silent = false } = {}) {
  if (!sessionId || state.watchBusy.has(sessionId)) return;
  state.watchBusy.add(sessionId);
  state.watchErrors.delete(sessionId);
  if (state.route.view === "inbox") renderInbox();
  if (state.route.view === "thread") renderThread();

  try {
    await watchSession(sessionId, host);
    state.watched.add(sessionId);
    if (!silent) showToast(`Watching ${sessionLabel(sessionId)}`, "ok");
  } catch (err) {
    const msg = err?.message || "Watch failed.";
    state.watchErrors.set(sessionId, msg);
    if (!silent) showToast(msg, "error");
  } finally {
    state.watchBusy.delete(sessionId);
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
  const sid = dom.callTargetSelect.value || null;
  const s = sid ? findSession(sid) : null;
  const host = sid === state.route.session ? state.route.host || sessionHost(s) : sessionHost(s);
  // Start synchronously inside tap for iOS AudioContext + getUserMedia.
  callController.start({
    session: sid,
    host,
    label: sid ? sessionLabel(sid) : "Panos",
  });
});

dom.muteBtn.addEventListener("click", () => callController.toggleMute());
dom.hangupBtn.addEventListener("click", () => callController.hangup());
dom.callNoticeClose.addEventListener("click", () => callController.clearNotice());
dom.callApprovalBanner.addEventListener("click", () => navigate("inbox"));

dom.callTargetSelect.addEventListener("change", () => {
  if (callController.isActive()) return;
  const sid = dom.callTargetSelect.value || null;
  const s = sid ? findSession(sid) : null;
  const host = sessionHost(s);
  callController.setTarget({
    session: sid,
    host,
    label: sid ? sessionLabel(sid) : "Panos",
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

// Delegated clicks for Inbox & Thread approval cards and session actions
document.addEventListener("click", (event) => {
  const btn = event.target.closest("button");
  if (!btn) return;

  if (btn.dataset.decide && btn.dataset.requestId) {
    handleDecide(btn.dataset.requestId, btn.dataset.decide === "approve");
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
    navigate("call", btn.dataset.callSession, btn.dataset.host || null);
    return;
  }
  if (btn.dataset.callDirect) {
    navigate("call");
    return;
  }
  if (btn.dataset.feedSession) {
    const sid = btn.dataset.feedSession;
    const s = findSession(sid);
    navigate("thread", sid, s ? sessionHost(s) : null);
  }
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
