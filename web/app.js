import {
  connectEvents,
  decideApproval,
  endSession,
  forgetSession,
  listSessions,
  replyQuestion,
  sayToSession,
  sessionHost,
  watchSession,
} from "./api.js";
import { CallController } from "./call.js";
import {
  getExistingPushSubscription,
  getPushStatus,
  postPushSubscription,
  registerServiceWorker,
  requestPushSubscription,
} from "./push.js";
import { loadDevicePrefs, renderSettings, saveDevicePrefs, toServerPushPrefs } from "./settings.js";
import { renderStartSession } from "./start.js";
import { renderVoices } from "./voices.js";

const MAX_FEED_ITEMS = 60;
const SESSION_POLL_MS = 15000;

const ICON_PHONE = `<svg viewBox="0 0 24 24" width="34" height="34" fill="none"><path d="M6.6 3.8h3.1c.5 0 .9.3 1 .8l.8 3.3c.1.4 0 .9-.4 1.2l-1.8 1.5a13.2 13.2 0 0 0 4.1 4.1l1.5-1.8c.3-.4.8-.5 1.2-.4l3.3.8c.5.1.8.5.8 1v3.1c0 .9-.7 1.6-1.6 1.6C10.5 19.6 4.4 13.5 5 5.4c0-.9.7-1.6 1.6-1.6Z" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></svg>`;
const ICON_WAVE = `<svg viewBox="0 0 24 24" width="34" height="34" fill="none"><path d="M4 12v0m4-4v8m4-11v14m4-10v6m4-3v0" stroke="currentColor" stroke-width="2.2" stroke-linecap="round"/></svg>`;
const ICON_MIC = `<svg viewBox="0 0 24 24" width="20" height="20" fill="none"><rect x="9" y="3" width="6" height="11" rx="3" stroke="currentColor" stroke-width="1.8"/><path d="M5 11a7 7 0 0 0 14 0M12 18v3m-3 0h6" stroke="currentColor" stroke-width="1.8" stroke-linecap="round"/></svg>`;
const ICON_MIC_OFF = `<svg viewBox="0 0 24 24" width="20" height="20" fill="none"><path d="M9 9v2a3 3 0 0 0 5.1 2.1M15 9.3V6a3 3 0 0 0-5.4-1.8M5 11a7 7 0 0 0 11.5 5.4M19 11a7 7 0 0 1-.5 2.6M12 18v3m-3 0h6M3 3l18 18" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"/></svg>`;

const PUSH_LABELS = { enabled: "Alerts on", denied: "Blocked", "ios-install": "Add to Home" };
const SSE_LABELS = { open: "Live", connecting: "Connecting…" };
const HTML_ESC = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };

const loadedPrefs = loadDevicePrefs();

const state = {
  route: { view: "call", section: null, session: null, host: null },
  sessions: [],
  sessionsError: "",
  acpAgents: new Map(),
  attachCallName: "Panos",
  meta: new Map(),
  approvals: new Map(),
  deciding: new Set(),
  questions: new Map(),
  replying: new Set(),
  sending: new Set(),
  feed: [],
  threads: new Map(),
  sseStatus: "connecting",
  pushStatus: { state: "off", subscribed: false },
  prefs: loadedPrefs.prefs,
  storageOk: loadedPrefs.storageOk,
  pushSync: { status: "idle", error: "" },
  call: null,
};

const $ = (id) => document.getElementById(id);
const dom = {
  app: $("app"),
  sseIndicator: $("sse-indicator"),
  pushBtn: $("push-btn"),
  pushBtnLabel: $("push-btn-label"),
  toast: $("toast"),
  viewCall: $("view-call"),
  viewInbox: $("view-inbox"),
  viewThread: $("view-thread"),
  viewSettings: $("view-settings"),
  settingsBody: $("settings-body"),
  settingsVoicesSection: $("settings-voices-section"),
  settingsVoices: $("settings-voices"),
  tabbar: $("tabbar"),
  tabCall: $("tab-call"),
  tabInbox: $("tab-inbox"),
  tabSettings: $("tab-settings"),
  tabCallLive: $("tab-call-live"),
  tabInboxBadge: $("tab-inbox-badge"),
  callApprovalBanner: $("call-approval-banner"),
  callApprovalText: $("call-approval-text"),
  callTargetSelect: $("call-target-select"),
  callNotice: $("call-notice"),
  callNoticeText: $("call-notice-text"),
  callNoticeClose: $("call-notice-close"),
  heroCallBtn: $("hero-call-btn"),
  heroCallIcon: $("hero-call-icon"),
  heroCallLabel: $("hero-call-label"),
  heroCallTimer: $("hero-call-timer"),
  callTitle: $("call-title"),
  callSubtitle: $("call-subtitle"),
  callControls: $("call-controls"),
  callCard: $("call-card"),
  callHints: $("call-hints"),
  muteBtn: $("mute-btn"),
  muteIcon: $("mute-icon"),
  muteLabel: $("mute-label"),
  hangupBtn: $("hangup-btn"),
  wakePill: $("wake-pill"),
  icePill: $("ice-pill"),
  callThreadLink: $("call-thread-link"),
  inboxApprovalsSection: $("inbox-approvals-section"),
  approvalsCount: $("approvals-count"),
  approvalsList: $("approvals-list"),
  sessionsCount: $("sessions-count"),
  sessionsError: $("sessions-error"),
  sessionsList: $("sessions-list"),
  refreshSessionsBtn: $("refresh-sessions-btn"),
  feedStatus: $("feed-status"),
  eventFeed: $("event-feed"),
  threadBackBtn: $("thread-back-btn"),
  threadTitle: $("thread-title"),
  threadId: $("thread-id"),
  threadPhase: $("thread-phase"),
  threadWatchBtn: $("thread-watch-btn"),
  threadCallBtn: $("thread-call-btn"),
  threadApprovals: $("thread-approvals"),
  threadMessages: $("thread-messages"),
  threadForm: $("thread-form"),
  threadError: $("thread-error"),
  threadInput: $("thread-input"),
  threadSendBtn: $("thread-send-btn"),
  remoteAudio: $("remote-audio"),
};

let toastTimer = null;
let callTickTimer = null;
let closeEvents = null;
let sessionPollTimer = null;
let sessionsInFlight = null;
let startSessionMounted = false;
let pushEnableInFlight = false;
let pushWriteInFlight = false;
let pushWriteQueued = false;
let pushWriteSub = null;
let pushRevision = 0;
let pushWriteWaiters = [];

function getMeta(sessionId) {
  let m = state.meta.get(sessionId);
  if (!m) {
    m = { watched: false, callable: false, watchedAt: 0, phase: "", watchBusy: false, notice: "", watchError: "", sendError: "", watchPromise: null };
    state.meta.set(sessionId, m);
  }
  return m;
}

const isCallable = (id) => Boolean(id && state.meta.get(id)?.callable);
const isWatching = (id) => Boolean(id && state.meta.get(id)?.watched && state.meta.get(id)?.callable);
const isCurrentThread = (id) => state.route.view === "thread" && state.route.session === id;
const escapeHtml = (text) => String(text ?? "").replace(/[&<>"']/g, (ch) => HTML_ESC[ch]);
const formatClock = (ts) => new Date(ts).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit", second: "2-digit" });
const basename = (path) => (path ? String(path).replace(/\/+$/, "").split("/").pop() || path : "");
const findSession = (id) => state.sessions.find((s) => s.id === id) || null;
const acpAgent = (id) => state.acpAgents.get(findSession(id)?.surface) || "";
const agentName = (id) => acpAgent(id) || state.attachCallName;
const resolveHost = (id) => state.route.host || sessionHost(findSession(id));

function applyAgentCatalog(data) {
  const entries = Array.isArray(data?.catalog) ? data.catalog : Array.isArray(data?.adapters) ? data.adapters : [];
  state.acpAgents.clear();
  for (const item of entries) {
    if (!item?.id) continue;
    if (item.mode === "start") state.acpAgents.set(item.id, item.name || item.id);
    else if ((item.mode === "host" || item.mode === "join") && item.call_name) state.attachCallName = item.call_name;
  }
  renderCall();
  renderActiveView();
}

function showToast(message, kind = "info") {
  if (!message) return;
  dom.toast.textContent = message;
  dom.toast.dataset.kind = kind;
  dom.toast.hidden = false;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { dom.toast.hidden = true; }, 4200);
}

function formatDuration(startedAt) {
  if (!startedAt) return "00:00";
  const sec = Math.max(0, Math.floor((Date.now() - startedAt) / 1000));
  return `${String(Math.floor(sec / 60)).padStart(2, "0")}:${String(sec % 60).padStart(2, "0")}`;
}

function sessionLabel(sessionId) {
  if (!sessionId) return "Panos";
  const s = findSession(sessionId);
  const agent = acpAgent(sessionId);
  return `${s?.name || basename(s?.cwd) || `Session ${sessionId.slice(0, 8)}`}${agent ? ` · ${agent}` : ""}`;
}

function parseRoute() {
  const [pathPart, queryPart = ""] = (window.location.hash || "#call").replace(/^#/, "").split("?");
  const params = new URLSearchParams(queryPart);
  const rawView = pathPart === "voices" ? "settings" : pathPart;
  const view = ["inbox", "thread", "settings"].includes(rawView) ? rawView : "call";
  return { view, section: pathPart === "voices" ? "voices" : null, session: params.get("session") || null, host: params.get("host") || null };
}

function navigate(view, session = null, host = null) {
  const params = new URLSearchParams();
  if (session) params.set("session", session);
  if (host) params.set("host", host);
  const next = `#${view}${params.toString() ? `?${params}` : ""}`;
  if (window.location.hash !== next) window.location.hash = next;
  else applyRoute();
}

function getThread(sessionId) {
  if (!state.threads.has(sessionId)) state.threads.set(sessionId, []);
  return state.threads.get(sessionId);
}

function renderActiveView({ session = null, includeCall = false } = {}) {
  if (includeCall && state.route.view === "call") renderCall();
  if (state.route.view === "inbox") renderInbox();
  if (state.route.view === "thread" && (!session || session === state.route.session)) renderThread();
  if (state.route.view === "settings") settingsView.render();
}

function persistPrefs() {
  state.storageOk = saveDevicePrefs(state.prefs);
}

function schedulePushWrite({ sub = null } = {}) {
  if (sub) pushWriteSub = sub;
  pushWriteQueued = true;
  return new Promise((resolve) => {
    pushWriteWaiters.push(resolve);
    if (!pushWriteInFlight) runPushWriteLoop();
  });
}

async function runPushWriteLoop() {
  pushWriteInFlight = true;
  let lastOk = false;
  try {
    while (pushWriteQueued) {
      pushWriteQueued = false;
      let rev = pushRevision;
      let sub = pushWriteSub;
      pushWriteSub = null;
      state.pushSync = { status: "syncing", error: "" };
      renderActiveView();
      try {
        if (!sub) sub = await getExistingPushSubscription();
        if (!sub) {
          if (!pushWriteSub) pushWriteQueued = false;
          if (state.prefs.pendingSync || state.prefs.enrollmentPending) {
            state.prefs = { ...state.prefs, pendingSync: false, enrollmentPending: false };
            persistPrefs();
          }
          state.pushStatus = await getPushStatus();
          state.pushSync = { status: "idle", error: "" };
          lastOk = false;
          renderPushButton();
          renderActiveView();
          continue;
        }

        rev = pushRevision;
        pushWriteQueued = false;
        const payload = toServerPushPrefs(state.prefs);
        await postPushSubscription(sub, payload);
        if (pushWriteQueued || pushRevision !== rev) {
          pushWriteQueued = true;
          pushWriteSub = sub;
          continue;
        }
        state.prefs = { ...state.prefs, pendingSync: false, enrollmentPending: false };
        persistPrefs();
        state.pushStatus = { state: "enabled", subscribed: true };
        state.pushSync = { status: "synced", error: "" };
        lastOk = true;
        renderPushButton();
        renderActiveView();
      } catch (err) {
        if (pushWriteQueued || pushRevision !== rev) {
          pushWriteQueued = true;
          if (sub) pushWriteSub = sub;
          continue;
        }
        const msg = err?.message || "Could not sync push preferences.";
        state.prefs = { ...state.prefs, pendingSync: true };
        persistPrefs();
        state.pushStatus = state.prefs.enrollmentPending
          ? { state: "unsynced", subscribed: true }
          : { state: "enabled", subscribed: true };
        state.pushSync = { status: "error", error: msg };
        lastOk = false;
        renderPushButton();
        renderActiveView();
        showToast(state.storageOk ? `Saved locally, not synced: ${msg}` : `Not synced: ${msg}`, "error");
      }
    }
  } finally {
    pushWriteInFlight = false;
    const waiters = pushWriteWaiters;
    pushWriteWaiters = [];
    for (const resolve of waiters) resolve(lastOk);
  }
}

function updatePushPref(nextPrefs) {
  pushRevision += 1;
  const hasSub = Boolean(state.pushStatus?.subscribed || pushEnableInFlight);
  state.prefs = hasSub ? { ...nextPrefs, pendingSync: true } : nextPrefs;
  persistPrefs();
  renderActiveView();
  if (pushWriteInFlight || (!pushEnableInFlight && state.pushStatus?.subscribed)) {
    schedulePushWrite();
  }
}

const loadVoices = renderVoices(dom.settingsVoices, showToast);
const settingsView = renderSettings(dom.settingsBody, {
  getPrefs: () => state.prefs,
  getStorageOk: () => state.storageOk,
  getPushStatus: () => state.pushStatus,
  getSyncState: () => state.pushSync,
  getSessions: () => ({ sessions: state.sessions, error: state.sessionsError }),
  getSessionInfo(s) {
    const m = state.meta.get(s.id);
    const watched = Boolean(m ? m.watched : s.watched);
    const callable = Boolean(m ? m.callable : s.callable);
    return {
      label: sessionLabel(s.id),
      host: sessionHost(s),
      displayHost: s.host || "",
      watched,
      callable,
      busy: Boolean(m?.watchBusy),
      error: m?.watchError || "",
    };
  },
  onToggleSilent() {
    updatePushPref({ ...state.prefs, silent: !state.prefs.silent });
  },
  onToggleBattery() {
    state.prefs = { ...state.prefs, batteryFriendly: !state.prefs.batteryFriendly };
    persistPrefs();
    if (state.prefs.batteryFriendly) stopSessionPoll();
    else startSessionPoll();
    renderActiveView();
  },
  onToggleKind(kind) {
    const disabled = new Set(state.prefs.disabled);
    if (disabled.has(kind)) disabled.delete(kind);
    else disabled.add(kind);
    updatePushPref({ ...state.prefs, disabled: [...disabled] });
  },
  onRetrySync() {
    if (!pushEnableInFlight || pushWriteInFlight) schedulePushWrite();
  },
  onRefreshSessions() {
    refreshSessions();
  },
  onWatch(sessionId, host) {
    handleWatch(sessionId, host);
  },
  onUnwatch(sessionId, host) {
    handleForget(sessionId, host);
  },
});

const callController = new CallController({
  audioEl: dom.remoteAudio,
  onState(snapshot) {
    state.call = snapshot;
    renderApprovalBadges();
    renderCall();
    syncCallTimer();
  },
  onLevel(level) {
    dom.app.style.setProperty("--audio-level", level.toFixed(3));
  },
});
state.call = callController.snapshot();

function syncCallTimer() {
  clearInterval(callTickTimer);
  callTickTimer = null;
  if (state.call?.state === "connected" && state.call.startedAt) {
    dom.heroCallTimer.textContent = formatDuration(state.call.startedAt);
    callTickTimer = setInterval(() => {
      if (state.call?.state === "connected") dom.heroCallTimer.textContent = formatDuration(state.call.startedAt);
    }, 500);
  }
}

function renderPushButton() {
  const { state: ps } = state.pushStatus;
  dom.pushBtn.dataset.state = ps;
  dom.pushBtnLabel.textContent = PUSH_LABELS[ps] || "Alerts";
}

function renderSseStatus() {
  dom.sseIndicator.dataset.status = state.sseStatus;
  const label = SSE_LABELS[state.sseStatus] || "Offline";
  dom.sseIndicator.title = `Event stream: ${label}`;
  dom.feedStatus.textContent = label;
}

function callableSessions() {
  return [...state.meta.entries()]
    .filter(([, m]) => m.callable)
    .sort(([, a], [, b]) => Number(b.watched) - Number(a.watched) || b.watchedAt - a.watchedAt)
    .map(([id]) => {
      const s = findSession(id);
      return { id, host: sessionHost(s), label: sessionLabel(id), displayHost: s?.host || "" };
    });
}

function defaultCallableTarget() {
  const first = callableSessions()[0];
  return first ? { session: first.id, host: first.host, label: first.label } : null;
}

function syncIdleCallTarget() {
  if (callController.isActive()) return;
  const current = state.call?.target?.session || null;
  if (isCallable(current)) return;
  const fallback = defaultCallableTarget();
  if (fallback) callController.setTarget(fallback);
  else if (current) callController.setTarget({ session: null, host: null, label: "No callable session" });
}

function renderTargetSelect() {
  const list = callableSessions();
  const activeSession = state.call?.target?.session || "";
  if (list.length === 0) {
    dom.callTargetSelect.innerHTML = `<option value="">No callable session</option>`;
    dom.callTargetSelect.value = "";
    dom.callTargetSelect.disabled = true;
    return;
  }
  const options = list.map(
    (item) => `<option value="${escapeHtml(item.id)}">${escapeHtml(item.label)}${escapeHtml(item.displayHost ? ` (${item.displayHost})` : "")}</option>`
  );
  if (activeSession && !list.some((item) => item.id === activeSession)) {
    options.push(`<option value="${escapeHtml(activeSession)}">${escapeHtml(sessionLabel(activeSession))}</option>`);
  }
  dom.callTargetSelect.innerHTML = options.join("");
  dom.callTargetSelect.value = isCallable(activeSession) ? activeSession : list[0].id;
  dom.callTargetSelect.disabled = callController.isActive();
}

function renderApprovalBadges() {
  const count = state.approvals.size + state.questions.size;
  dom.tabInboxBadge.textContent = String(count);
  dom.tabInboxBadge.hidden = count === 0;
  // During a call the call screen shows its own card.
  dom.callApprovalBanner.hidden = count === 0 || Boolean(state.call?.panos?.card);
  if (count === 0) return;
  if (state.approvals.size > 0) {
    const first = state.approvals.values().next().value;
    dom.callApprovalText.textContent = count === 1 ? `Approval waiting · ${first.tool}` : `${count} items waiting`;
  } else {
    dom.callApprovalText.textContent = count === 1 ? "Question waiting" : `${count} questions waiting`;
  }
}

function renderCall() {
  const c = state.call;
  dom.app.dataset.callState = c.state;
  dom.tabCallLive.hidden = !callController.isActive();
  renderTargetSelect();

  dom.callNotice.hidden = !c.notice;
  if (c.notice) {
    dom.callNoticeText.textContent = c.notice;
    dom.callNotice.dataset.kind = c.noticeKind;
  }

  const targetSession = c.target.session;
  const targetCallable = isCallable(targetSession);
  const label = targetSession ? sessionLabel(targetSession) : "No callable session";
  dom.callTitle.textContent = label;
  const panos = c.state === "connected" ? c.panos : null;
  dom.callCard.hidden = !panos?.card;
  dom.callCard.innerHTML = panos?.card ? callCardHtml(panos.card) : "";
  dom.viewCall.toggleAttribute("data-has-card", Boolean(panos?.card));
  dom.callHints.hidden = !panos;
  dom.callHints.innerHTML = panos ? `<span class="micro-label">You can say</span> ${escapeHtml(panos.hints)}${panos.notice ? `<br />${escapeHtml(panos.notice)}` : ""}` : "";
  dom.callSubtitle.dataset.state = panos && !c.muted ? panos.state : "";

  if (c.state === "idle") {
    const anyWatched = [...state.meta.values()].some((m) => m.watched);
    dom.heroCallIcon.innerHTML = ICON_PHONE;
    dom.heroCallLabel.textContent = "Call";
    dom.heroCallTimer.hidden = true;
    dom.heroCallBtn.disabled = !targetCallable;
    dom.heroCallBtn.setAttribute("aria-label", targetCallable ? `Call ${label}` : "No callable session");
    dom.callSubtitle.textContent = targetCallable
      ? `Tap Call to talk to ${agentName(targetSession)}. On the call, say “help” anytime.`
      : anyWatched
        ? "Watched session is uncallable. Type /attach pair in that terminal to reconnect."
        : "No callable session. Type /attach pair in a PanCode terminal, or start an agent session in Inbox.";
    dom.callControls.hidden = true;
  } else {
    dom.heroCallIcon.innerHTML = ICON_WAVE;
    dom.heroCallBtn.disabled = false;
    dom.callControls.hidden = false;
    if (c.state === "connecting") {
      dom.heroCallLabel.textContent = "Connecting";
      dom.heroCallTimer.hidden = true;
      dom.heroCallBtn.setAttribute("aria-label", "Cancel call");
      dom.callSubtitle.textContent = "Negotiating WebRTC audio…";
    } else {
      dom.heroCallLabel.textContent = c.reconnecting ? "Reconnecting" : c.muted ? "Muted" : "Live";
      dom.heroCallTimer.textContent = formatDuration(c.startedAt);
      dom.heroCallTimer.hidden = false;
      dom.heroCallBtn.setAttribute("aria-label", "Hang up call");
      const busy = { thinking: "is thinking", speaking: "is speaking" }[panos?.state];
      dom.callSubtitle.textContent = c.reconnecting ? "Connection lost. Waiting for the network…" : c.muted ? "Microphone muted" : busy ? `${panos.name} ${busy}` : panos ? "Listening" : "Connected";
    }
  }

  dom.muteBtn.setAttribute("aria-pressed", String(c.muted));
  dom.muteIcon.innerHTML = c.muted ? ICON_MIC_OFF : ICON_MIC;
  dom.muteLabel.textContent = c.muted ? "Unmute" : "Mute";
  dom.wakePill.hidden = !c.wakeLocked;
  dom.icePill.hidden = !callController.isActive();
  if (callController.isActive()) dom.icePill.textContent = `ICE ${c.iceState}`;
  dom.callThreadLink.hidden = !targetSession;
}

// The call screen's open card. Its taps go to the call itself, so a card that needs a tap is decided in the call.
function callCardHtml(card) {
  const id = escapeHtml(card.id);
  const pill = card.voice ? `<span class="tier-pill tier-pill-voice">Voice ok</span>` : `<span class="tier-pill tier-pill-tap">Tap only</span>`;
  const actions =
    card.kind === "approval"
      ? card.tap
        ? `<button type="button" class="btn-deny" data-tap-id="${id}" data-allow="false">Deny</button><button type="button" class="btn-approve" data-tap-id="${id}" data-allow="true">Approve</button>`
        : ""
      : (card.options || []).map((o) => `<button type="button" class="action-btn" data-tap-id="${id}" data-option="${escapeHtml(o)}">${escapeHtml(o)}</button>`).join("");
  return `<article class="card approval-card">
    <div class="approval-top"><span class="tool-badge">${escapeHtml(card.title)}</span>${pill}</div>
    <p class="approval-reason">${escapeHtml(card.text)}</p>
    ${actions ? `<div class="approval-actions">${actions}</div>` : ""}
  </article>`;
}

function questionCardHtml(qEvent) {
  const busy = state.replying.has(qEvent.request_id);
  const dis = busy ? "disabled" : "";
  const id = escapeHtml(qEvent.request_id);
  const questions = Array.isArray(qEvent.questions) ? qEvent.questions : [];
  const metaHtml = `<div class="approval-meta"><span>${escapeHtml(sessionLabel(qEvent.session))}</span></div>`;

  if (questions.length === 1 && questions[0]) {
    const q = questions[0];
    const opts = Array.isArray(q.options) ? q.options : [];
    const optButtons =
      opts.length > 0 && !q.multi_select
        ? `<div class="approval-actions">${opts
            .map((o) => `<button type="button" class="action-btn" data-reply-option="${escapeHtml(o.label)}" data-question-id="${id}" ${dis}>${escapeHtml(o.label)}</button>`)
            .join("")}</div>`
        : "";
    const freeForm =
      q.allow_free_text !== false || (q.multi_select && opts.length > 0)
        ? `<form class="composer-row" data-question-form="${id}">
            ${q.multi_select && opts.length > 0 ? `<select class="target-select" name="opt_0" multiple aria-label="Select options" ${dis}>${opts.map((o) => `<option value="${escapeHtml(o.label)}">${escapeHtml(o.label)}</option>`).join("")}</select>` : ""}
            ${q.allow_free_text !== false ? `<input type="text" class="composer-input" name="text_0" placeholder="Type a reply…" aria-label="Reply to question" ${dis} />` : ""}
            <button type="submit" class="btn-approve" ${dis}>Reply</button>
          </form>`
        : "";
    return `<article class="card approval-card" data-question-id="${id}">
      <div class="approval-top"><span class="tool-badge">Question</span><span class="tier-pill tier-pill-voice">Voice or text</span></div>
      <p class="approval-reason">${escapeHtml(q.question || "Question")}</p>
      ${optButtons}${metaHtml}${freeForm}
    </article>`;
  }

  const fields = questions
    .map((q, idx) => {
      const opts = Array.isArray(q.options) ? q.options : [];
      const selectEl = opts.length
        ? `<select class="target-select" name="opt_${idx}" ${q.multi_select ? "multiple" : ""} aria-label="Options for question ${idx + 1}" ${dis}>${q.multi_select ? "" : `<option value="">Choose option…</option>`}${opts.map((o) => `<option value="${escapeHtml(o.label)}">${escapeHtml(o.label)}</option>`).join("")}</select>`
        : "";
      const inputEl =
        q.allow_free_text !== false
          ? `<input type="text" class="composer-input" name="text_${idx}" placeholder="Answer ${idx + 1}…" aria-label="Answer for question ${idx + 1}" ${dis} />`
          : "";
      return `<p class="approval-reason">${idx + 1}. ${escapeHtml(q.question || "Question")}</p>${selectEl}${inputEl}`;
    })
    .join("");

  return `<article class="card approval-card" data-question-id="${id}">
    <div class="approval-top"><span class="tool-badge">Questions (${questions.length})</span><span class="tier-pill tier-pill-voice">Voice or text</span></div>
    <form class="stack" data-question-form="${id}">${fields}${metaHtml}<div class="approval-actions"><button type="submit" class="btn-approve" ${dis}>Send all answers</button></div></form>
  </article>`;
}

function approvalCardHtml(a) {
  const dis = state.deciding.has(a.request_id) ? "disabled" : "";
  const id = escapeHtml(a.request_id);
  const consequences = a.consequence?.length
    ? `<ul class="consequence-list">${a.consequence.map((c) => `<li>${escapeHtml(c)}</li>`).join("")}</ul>`
    : "";
  return `
    <article class="card approval-card" data-request-id="${id}">
      <div class="approval-top">
        <span class="tool-badge">${escapeHtml(a.tool)}</span>
        <span class="tier-pill ${a.voice_approvable ? "tier-pill-voice" : "tier-pill-tap"}">${a.voice_approvable ? "Voice ok" : "Tap only"}</span>
      </div>
      <p class="approval-reason">${escapeHtml(a.reason || "Action requires approval.")}</p>
      ${consequences}
      <div class="approval-meta">
        <span>${escapeHtml(sessionLabel(a.session))}</span>
        ${a.action_class ? `<span>· ${escapeHtml(a.action_class)}</span>` : ""}
      </div>
      <div class="approval-actions">
        <button type="button" class="btn-deny" data-decide="deny" data-request-id="${id}" ${dis}>Deny</button>
        <button type="button" class="btn-approve" data-decide="approve" data-request-id="${id}" ${dis}>Approve</button>
      </div>
    </article>
  `;
}

function feedSummary(ev) {
  switch (ev.type) {
    case "said": return ev.text;
    case "phase": return `Phase → ${ev.phase}`;
    case "approval": return `${ev.tool}: ${ev.reason}`;
    case "approval_closed": return `Approval ${ev.status}`;
    case "question": return ev.questions?.[0]?.question || "Question opened";
    case "question_closed": return `Question ${ev.status}`;
    case "run_event": return ev.summary || ev.kind;
    case "page": return ev.text;
    case "watched": return `Connected as ${ev.role || "pair"}`;
    case "manifest": return `Role updated: ${ev.role || ""}`;
    case "closed": return `Line closed: ${ev.reason}`;
    default: return "";
  }
}

function renderInbox() {
  const approvals = [...state.approvals.values()];
  const questions = [...state.questions.values()];
  const pendingCount = approvals.length + questions.length;
  dom.inboxApprovalsSection.hidden = pendingCount === 0;
  dom.approvalsCount.textContent = String(pendingCount);
  dom.approvalsList.innerHTML = [...approvals.map(approvalCardHtml), ...questions.map(questionCardHtml)].join("");

  dom.sessionsCount.textContent = String(state.sessions.length);
  dom.sessionsError.textContent = state.sessionsError;
  dom.sessionsError.hidden = !state.sessionsError;

  dom.sessionsList.innerHTML =
    state.sessions.length === 0
      ? `<div class="empty-card"><span>No live PanCode sessions reported. Run /attach pair in a PanCode terminal to make a session callable.</span></div>`
      : state.sessions
          .map((s) => {
            const m = state.meta.get(s.id);
            const title = sessionLabel(s.id);
            const phase = m?.phase || s.activity?.state || "";
            const isWatched = Boolean(m ? m.watched : s.watched);
            const callable = Boolean(m ? m.callable : s.callable);
            const watching = isWatched && callable;
            const closedWatched = isWatched && !callable;
            const host = sessionHost(s);
            const hostAttr = host ? ` data-host="${escapeHtml(host)}"` : "";
            const statusPill = closedWatched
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
                  ${s.model && !acpAgent(s.id) ? `<span>· ${escapeHtml(s.model)}</span>` : ""}
                </div>
                ${closedWatched ? `<div class="inline-error">Line closed. Type /attach pair in that terminal to reconnect.</div>` : ""}
                ${m?.watchError ? `<div class="inline-error">${escapeHtml(m.watchError)}</div>` : ""}
                ${watching && m?.notice ? `<div class="micro-status">${escapeHtml(m.notice)}</div>` : ""}
                <div class="session-actions">
                  ${acpAgent(s.id) ? `<button type="button" class="action-btn action-btn-end" data-end-session="${escapeHtml(s.id)}">End</button>` : ""}
                  ${closedWatched ? `<button type="button" class="action-btn action-btn-end" data-forget-session="${escapeHtml(s.id)}"${hostAttr}>Forget</button>` : ""}
                  <button type="button" class="action-btn ${watching ? "action-btn-watching" : ""}" data-watch-session="${escapeHtml(s.id)}"${hostAttr} ${m?.watchBusy ? "disabled" : ""}>${m?.watchBusy ? "…" : watching ? "Watching" : closedWatched ? "Reconnect" : "Watch"}</button>
                  <button type="button" class="action-btn" data-reply-session="${escapeHtml(s.id)}"${hostAttr}>Reply</button>
                  <button type="button" class="action-btn action-btn-call" data-call-session="${escapeHtml(s.id)}"${hostAttr} ${closedWatched ? "disabled" : ""}>Call</button>
                </div>
              </article>
            `;
          })
          .join("");

  dom.eventFeed.innerHTML =
    state.feed.length === 0
      ? `<div class="empty-card">Watch a session to stream its updates and approvals here.</div>`
      : state.feed
          .map(
            (ev) => `
              <button type="button" class="feed-item" data-feed-session="${escapeHtml(ev.session || "")}">
                <span class="feed-item-top">
                  <span class="feed-tag" data-type="${escapeHtml(ev.type)}">${escapeHtml(ev.type.replace("_", " "))}</span>
                  <span>${escapeHtml(ev.session ? sessionLabel(ev.session) : "")} · ${formatClock(ev.ts)}</span>
                </span>
                <span class="feed-text">${escapeHtml(feedSummary(ev))}</span>
              </button>
            `
          )
          .join("");
}

function renderThread() {
  const sid = state.route.session;
  if (!sid) return;
  const m = state.meta.get(sid);
  const name = agentName(sid);

  dom.threadTitle.textContent = sessionLabel(sid);
  dom.threadInput.placeholder = `Message ${name}…`;
  dom.threadId.textContent = sid;

  const phase = m?.phase || findSession(sid)?.activity?.state || "";
  dom.threadPhase.textContent = phase;
  dom.threadPhase.dataset.phase = phase;
  dom.threadPhase.hidden = !phase;

  const watching = Boolean(m?.watched && m?.callable);
  const closedWatched = Boolean(m?.watched) && !m?.callable;
  dom.threadWatchBtn.textContent = m?.watchBusy ? "…" : watching ? "Watching" : closedWatched ? "Reconnect" : "Watch";
  dom.threadWatchBtn.dataset.active = String(watching);
  dom.threadWatchBtn.disabled = Boolean(m?.watchBusy);
  dom.threadCallBtn.disabled = closedWatched;
  dom.threadSendBtn.disabled = state.sending.has(sid);
  const threadError = m?.sendError || m?.watchError || m?.notice || "";
  dom.threadError.textContent = threadError;
  dom.threadError.hidden = !threadError;

  const sessionApprovals = [...state.approvals.values()].filter((a) => a.session === sid);
  const sessionQuestions = [...state.questions.values()].filter((q) => q.session === sid);
  dom.threadApprovals.hidden = sessionApprovals.length === 0 && sessionQuestions.length === 0;
  dom.threadApprovals.innerHTML = [
    ...sessionApprovals.map(approvalCardHtml),
    ...sessionQuestions.map(questionCardHtml),
  ].join("");

  const messages = getThread(sid);
  if (messages.length === 0) {
    dom.threadMessages.innerHTML = `<div class="empty-card">No messages yet. Say something to ${name} or tap Watch to stream this session.</div>`;
  } else {
    dom.threadMessages.innerHTML = messages
      .map((msg) => {
        if (msg.role === "system") return `<div class="msg-system">${escapeHtml(msg.text)}</div>`;
        const cls = msg.role === "user" ? "msg msg-user" : msg.kind === "note" ? "msg msg-note" : "msg msg-panos";
        const sender = msg.role === "user" ? "You" : msg.kind === "note" ? `${name} · note` : name;
        return `<div class="${cls}"><span class="msg-body">${escapeHtml(msg.text)}</span><span class="msg-meta">${sender} · ${formatClock(msg.ts)}</span></div>`;
      })
      .join("");
    dom.threadMessages.scrollTop = dom.threadMessages.scrollHeight;
  }
}

function applyRoute({ refresh = true } = {}) {
  const route = parseRoute();
  if (route.view === "thread" && !route.session) return navigate("inbox");
  state.route = route;

  dom.viewCall.hidden = route.view !== "call";
  dom.viewInbox.hidden = route.view !== "inbox";
  dom.viewThread.hidden = route.view !== "thread";
  dom.viewSettings.hidden = route.view !== "settings";
  dom.tabbar.hidden = route.view === "thread";
  for (const tab of [dom.tabCall, dom.tabInbox, dom.tabSettings]) {
    tab.setAttribute("aria-current", tab.dataset.tab === route.view ? "page" : "false");
  }

  if (route.view === "call" && !callController.isActive()) {
    callController.setTarget(
      route.session
        ? { session: route.session, host: resolveHost(route.session), label: sessionLabel(route.session) }
        : defaultCallableTarget() || { session: null, host: null, label: "No callable session" }
    );
  }

  const visible = document.visibilityState === "visible";
  if (route.view === "inbox") {
    renderInbox();
    if (refresh && visible) refreshSessions();
  } else if (route.view === "thread") {
    getMeta(route.session).sendError = "";
    renderThread();
    if (visible && !isWatching(route.session)) handleWatch(route.session, resolveHost(route.session), { silent: true });
  } else if (route.view === "settings") {
    settingsView.render();
    if (refresh && visible) refreshSessions();
    if (visible) loadVoices();
    if (route.section === "voices") dom.settingsVoicesSection.scrollIntoView?.({ behavior: "auto", block: "start" });
  } else {
    renderCall();
  }
}

function handleEvent(ev) {
  if (ev.session && ev.type !== "closed") {
    const m = getMeta(ev.session);
    m.watched = m.callable = true;
    m.watchError = "";
    if (!m.watchedAt) m.watchedAt = Date.now() / 1000;
    if (typeof ev.notice === "string") m.notice = ev.notice;
  }

  const replayed =
    (ev.type === "approval" || ev.type === "question") &&
    ev.request_id &&
    (state.approvals.has(ev.request_id) ||
      state.questions.has(ev.request_id) ||
      state.feed.some((m) => m.type === ev.type && m.request_id === ev.request_id));
  // A streamed talk reply arrives as one said event per clause, each carrying the whole reply so far.
  const sameTalk = (m) => ev.talk && m.talk === ev.talk;
  const streamed = ev.type === "said" && state.feed.find(sameTalk);
  if (streamed) streamed.text = ev.text;
  else if (!replayed) {
    state.feed.unshift(ev);
    if (state.feed.length > MAX_FEED_ITEMS) state.feed.length = MAX_FEED_ITEMS;
  }

  if (ev.type === "said" && ev.session) {
    const thread = getThread(ev.session);
    const prev = thread.find(sameTalk);
    if (prev) prev.text = ev.text;
    else thread.push({ role: "panos", kind: ev.kind, text: ev.text, ts: ev.ts, talk: ev.talk });
  } else if (ev.type === "phase" && ev.session) {
    getMeta(ev.session).phase = ev.phase;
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
    if (typeof ev.watched_at === "number") getMeta(ev.session).watchedAt = ev.watched_at;
  } else if (ev.type === "closed" && ev.session) {
    const m = getMeta(ev.session);
    m.watched = true;
    m.callable = false;
    m.phase = "";
    getThread(ev.session).push({
      role: "system",
      text: acpAgent(ev.session)
        ? `Session ended: ${ev.reason}. Start it again from its project's history.`
        : `Line closed: ${ev.reason}. Type /attach pair in that terminal to reconnect.`,
      ts: ev.ts,
    });
  }

  syncIdleCallTarget();
  renderApprovalBadges();
  renderActiveView({ session: ev.session, includeCall: true });
}

async function refreshSessions() {
  if (sessionsInFlight) return sessionsInFlight;
  sessionsInFlight = (async () => {
    try {
      state.sessions = await listSessions();
      state.sessionsError = "";
      for (const m of state.meta.values()) m.watched = m.callable = false;
      for (const s of state.sessions) {
        const m = getMeta(s.id);
        if (s.watched) {
          m.watched = true;
          if (typeof s.watched_at === "number") m.watchedAt = s.watched_at;
        }
        if (s.callable) m.callable = true;
        m.notice = s.notice || "";
      }
    } catch (err) {
      state.sessionsError = err?.message || "Could not load sessions.";
    } finally {
      sessionsInFlight = null;
    }
    syncIdleCallTarget();
    renderCall();
    renderActiveView();
  })();
  return sessionsInFlight;
}

async function handleWatch(sessionId, host = null, { silent = false } = {}) {
  const m = sessionId ? getMeta(sessionId) : null;
  if (!m) return false;
  if (m.watchPromise) return m.watchPromise;
  m.watchBusy = true;
  m.watchError = "";
  renderActiveView();

  m.watchPromise = (async () => {
    let ok = false;
    try {
      await watchSession(sessionId, host);
      m.watched = m.callable = true;
      m.watchedAt = Date.now() / 1000;
      ok = true;
      if (!silent) showToast(`Watching ${sessionLabel(sessionId)}`, "ok");
    } catch (err) {
      m.watchError = err?.message || "Watch failed.";
      if (!silent) showToast(m.watchError, "error");
    } finally {
      m.watchBusy = false;
      m.watchPromise = null;
      syncIdleCallTarget();
      renderCall();
      renderActiveView();
    }
    return ok;
  })();
  return m.watchPromise;
}

async function handleForget(sessionId, host = null) {
  const m = sessionId ? getMeta(sessionId) : null;
  if (!m || m.watchBusy) return false;
  m.watchBusy = true;
  m.watchError = "";
  renderActiveView();

  let ok = false;
  try {
    await forgetSession(sessionId, host);
    m.watched = false;
    const normHost = host || null;
    for (const [rid, item] of [...state.approvals.entries()]) {
      if (item.session === sessionId && (item.host || null) === normHost) {
        state.approvals.delete(rid);
        state.deciding.delete(rid);
      }
    }
    for (const [qid, item] of [...state.questions.entries()]) {
      if (item.session === sessionId && (item.host || null) === normHost) {
        state.questions.delete(qid);
        state.replying.delete(qid);
      }
    }
    ok = true;
    renderApprovalBadges();
    showToast("Stopped watching session.", "ok");
  } catch (err) {
    m.watchError = err?.message || "Could not stop watching session.";
    showToast(m.watchError, "error");
  } finally {
    m.watchBusy = false;
    await refreshSessions();
  }
  return ok;
}

async function runCardAction(map, busySet, requestId, action, okMsg, failMsg) {
  if (!requestId || busySet.has(requestId)) return;
  busySet.add(requestId);
  renderActiveView();
  try {
    await action();
    map.delete(requestId);
    showToast(okMsg, "ok");
  } catch (err) {
    showToast(err?.message || failMsg, "error");
  } finally {
    busySet.delete(requestId);
    renderApprovalBadges();
    renderActiveView();
  }
}

async function handleSendThread(event) {
  event.preventDefault();
  const sid = state.route.session;
  const raw = dom.threadInput.value;
  const text = raw.trim();
  if (!sid || !text || state.sending.has(sid)) return;

  const m = getMeta(sid);
  state.sending.add(sid);
  m.sendError = "";
  dom.threadSendBtn.disabled = true;
  dom.threadError.textContent = "";
  dom.threadError.hidden = true;
  dom.threadInput.value = "";
  dom.threadInput.style.height = "auto";
  const host = resolveHost(sid);
  let entry = null;

  try {
    if (!isWatching(sid)) {
      const ok = await handleWatch(sid, host, { silent: true });
      if (!ok || !isWatching(sid)) {
        if (!m.watchError) m.sendError = "Could not watch session.";
        if (isCurrentThread(sid)) {
          if (!dom.threadInput.value) dom.threadInput.value = raw;
          renderThread();
        }
        return;
      }
    }

    const thread = getThread(sid);
    entry = { role: "user", text, ts: Date.now() };
    thread.push(entry);
    if (isCurrentThread(sid)) renderThread();

    await sayToSession(sid, text, host);
    m.sendError = "";
    if (isCurrentThread(sid)) renderThread();
  } catch (err) {
    if (entry) {
      const thread = getThread(sid);
      const idx = thread.indexOf(entry);
      if (idx !== -1) thread.splice(idx, 1);
    }
    m.sendError = err?.message || "Message refused.";
    if (isCurrentThread(sid)) {
      if (!dom.threadInput.value) dom.threadInput.value = raw;
      renderThread();
    }
  } finally {
    state.sending.delete(sid);
    dom.threadSendBtn.disabled = state.route.view === "thread" ? state.sending.has(state.route.session) : false;
  }
}

// Event wiring
dom.heroCallBtn.addEventListener("click", () => {
  if (callController.isActive()) return callController.hangup();
  const sid = dom.callTargetSelect.value || state.call?.target?.session || null;
  if (!isCallable(sid)) return;
  const host = sid === state.route.session ? resolveHost(sid) : sessionHost(findSession(sid));
  // Start synchronously inside tap for iOS AudioContext + getUserMedia.
  callController.start({ session: sid, host, label: sessionLabel(sid) });
});

dom.muteBtn.addEventListener("click", () => callController.toggleMute());
dom.hangupBtn.addEventListener("click", () => callController.hangup());
dom.callNoticeClose.addEventListener("click", () => callController.clearNotice());
dom.callApprovalBanner.addEventListener("click", () => navigate("inbox"));

dom.callTargetSelect.addEventListener("change", () => {
  if (callController.isActive()) return;
  const sid = dom.callTargetSelect.value || null;
  if (!sid) return;
  const host = sessionHost(findSession(sid));
  callController.setTarget({ session: sid, host, label: sessionLabel(sid) });
  navigate("call", sid, host);
});

dom.callThreadLink.addEventListener("click", () => {
  const t = state.call?.target;
  if (t?.session) navigate("thread", t.session, t.host);
});

dom.refreshSessionsBtn.addEventListener("click", refreshSessions);

dom.pushBtn.addEventListener("click", async () => {
  if (pushEnableInFlight) return;
  pushEnableInFlight = true;
  dom.pushBtn.disabled = true;
  try {
    const sub = await requestPushSubscription();
    if (state.pushStatus.state !== "enabled" || state.prefs.enrollmentPending) {
      state.prefs = { ...state.prefs, enrollmentPending: true, pendingSync: true };
      persistPrefs();
      state.pushStatus = { state: "unsynced", subscribed: true };
      renderPushButton();
    }
    const ok = await schedulePushWrite({ sub });
    if (ok) showToast("Push alerts enabled.", "ok");
  } catch (err) {
    const probed = await getPushStatus();
    if (probed.lookupError && (state.prefs.pendingSync || state.prefs.enrollmentPending)) {
      state.pushStatus = { state: state.prefs.enrollmentPending ? "unsynced" : "enabled", subscribed: true };
    } else {
      state.pushStatus =
        state.prefs.enrollmentPending && probed.subscribed
          ? { state: "unsynced", subscribed: true }
          : { state: probed.state, subscribed: probed.subscribed };
    }
    renderPushButton();
    renderActiveView();
    showToast(err?.message || "Could not enable push alerts.", "error");
  } finally {
    pushEnableInFlight = false;
    dom.pushBtn.disabled = false;
  }
});

document.addEventListener("click", (event) => {
  const btn = event.target.closest("button");
  if (!btn) return;
  const d = btn.dataset;
  if (d.tapId) {
    btn.disabled = true;
    callController.tap(d.tapId, d.option ? { option: d.option } : { allow: d.allow === "true" });
  } else if (d.decide && d.requestId) {
    const allow = d.decide === "approve";
    runCardAction(state.approvals, state.deciding, d.requestId, () => decideApproval(d.requestId, allow), allow ? "Approved." : "Denied.", "Could not submit decision.");
  } else if (d.replyOption && d.questionId) {
    runCardAction(state.questions, state.replying, d.questionId, () => replyQuestion(d.questionId, [{ options: [d.replyOption], text: "" }]), "Reply sent.", "Could not submit reply.");
  } else if (d.watchSession) {
    handleWatch(d.watchSession, d.host || null);
  } else if (d.replySession) {
    navigate("thread", d.replySession, d.host || null);
  } else if (d.callSession) {
    const host = d.host || null;
    if (isCallable(d.callSession)) navigate("call", d.callSession, host);
    else handleWatch(d.callSession, host).then((ok) => ok && navigate("call", d.callSession, host));
  } else if (d.endSession) {
    // Only a session PanVoice started can be ended from here; its history stays resumable.
    if (!window.confirm(`End ${sessionLabel(d.endSession)}? You can resume it later from its project's history.`)) return;
    endSession(d.endSession)
      .then(() => showToast("Session ended.", "ok"))
      .catch((err) => showToast(err?.message || "Could not end the session.", "error"))
      .finally(refreshSessions);
  } else if (d.forgetSession) {
    handleForget(d.forgetSession, d.host || null);
  } else if (d.feedSession) {
    navigate("thread", d.feedSession, sessionHost(findSession(d.feedSession)));
  }
});

document.addEventListener("submit", (event) => {
  const form = event.target.closest("form[data-question-form]");
  if (!form) return;
  event.preventDefault();
  const qid = form.dataset.questionForm;
  const qEvent = state.questions.get(qid);
  if (!qid || !qEvent) return;
  const answers = (qEvent.questions || []).map((_, idx) => {
    const sel = form.querySelector(`select[name="opt_${idx}"]`);
    const inp = form.querySelector(`input[name="text_${idx}"]`);
    return {
      options: sel ? Array.from(sel.selectedOptions, (o) => o.value).filter(Boolean) : [],
      text: inp?.value?.trim() || "",
    };
  });
  if (answers.some((a) => a.options.length === 0 && !a.text)) {
    return showToast("Answer every question before sending.", "error");
  }
  runCardAction(state.questions, state.replying, qid, () => replyQuestion(qid, answers), "Reply sent.", "Could not submit reply.");
});

dom.threadBackBtn.addEventListener("click", () => navigate("inbox"));
dom.threadWatchBtn.addEventListener("click", () => handleWatch(state.route.session, resolveHost(state.route.session)));
dom.threadCallBtn.addEventListener("click", () => navigate("call", state.route.session, resolveHost(state.route.session)));
dom.threadForm.addEventListener("submit", handleSendThread);
dom.threadInput.addEventListener("input", () => {
  dom.threadInput.style.height = "auto";
  dom.threadInput.style.height = `${Math.min(dom.threadInput.scrollHeight, 120)}px`;
});
dom.threadInput.addEventListener("keydown", (event) => {
  if (event.key === "Enter" && !event.shiftKey) {
    event.preventDefault();
    if (!dom.threadSendBtn.disabled) dom.threadForm.requestSubmit();
  }
});

window.addEventListener("hashchange", () => applyRoute());

if ("serviceWorker" in navigator) {
  navigator.serviceWorker.addEventListener("message", ({ data: msg }) => {
    if (!msg) return;
    if (msg.type === "navigate" && msg.hash) {
      window.location.hash = msg.hash;
    } else if (msg.type === "approval_decided" && msg.request_id) {
      state.approvals.delete(msg.request_id);
      renderApprovalBadges();
      renderActiveView();
    }
  });
}

function ensureStartSession() {
  if (startSessionMounted) return;
  startSessionMounted = true;
  renderStartSession($("start-session"), {
    onCatalog: applyAgentCatalog,
    onShowLive() {
      refreshSessions();
      dom.sessionsList.scrollIntoView?.({ behavior: "smooth", block: "nearest" });
      (dom.sessionsList.querySelector("button") || dom.refreshSessionsBtn)?.focus?.();
    },
    async onStart(target) {
      await refreshSessions();
      if (target?.agent === "pancode") {
        showToast(`Started PanCode session ${String(target.session_id || "").slice(0, 8)} — open in Live sessions`);
        dom.sessionsList.scrollIntoView?.({ behavior: "smooth", block: "nearest" });
        return;
      }
      if (await handleWatch(target.session_id, null, { silent: true })) navigate("thread", target.session_id);
    },
  });
}

function stopSessionPoll() {
  if (sessionPollTimer === null) return;
  clearInterval(sessionPollTimer);
  sessionPollTimer = null;
}

function startSessionPoll() {
  if (sessionPollTimer !== null || document.visibilityState !== "visible" || state.prefs.batteryFriendly) return;
  sessionPollTimer = setInterval(() => {
    if (document.visibilityState === "visible" && !state.prefs.batteryFriendly) refreshSessions();
  }, SESSION_POLL_MS);
}

function stopLive() {
  if (closeEvents) {
    const close = closeEvents;
    closeEvents = null;
    close();
  }
  stopSessionPoll();
  state.sseStatus = "closed";
  renderSseStatus();
}

function startLive({ refresh = true } = {}) {
  if (document.visibilityState !== "visible") return;
  const wasLive = closeEvents !== null;
  ensureStartSession();
  if (!closeEvents) {
    closeEvents = connectEvents({
      onEvent: handleEvent,
      onStatus(status) {
        state.sseStatus = status;
        if (status === "open") {
          state.approvals.clear();
          state.questions.clear();
          state.deciding.clear();
          state.replying.clear();
          renderApprovalBadges();
          renderActiveView({ includeCall: true });
        }
        renderSseStatus();
      },
    });
  }
  startSessionPoll();
  if (refresh && !wasLive) {
    refreshSessions();
    if (state.route.view === "settings") loadVoices();
    else if (state.route.view === "thread" && !isWatching(state.route.session)) {
      handleWatch(state.route.session, resolveHost(state.route.session), { silent: true });
    }
  }
}

document.addEventListener("visibilitychange", () => {
  if (document.visibilityState === "visible") startLive();
  else stopLive();
});
window.addEventListener("pagehide", stopLive);
window.addEventListener("pageshow", () => {
  if (document.visibilityState === "visible") startLive();
});

async function boot() {
  registerServiceWorker();
  const probed = await getPushStatus();
  if (probed.subscribed) {
    state.pushStatus = state.prefs.enrollmentPending ? { state: "unsynced", subscribed: true } : probed;
    if (state.prefs.pendingSync || state.prefs.enrollmentPending) {
      state.pushSync = { status: "unsynced", error: "" };
    }
  } else if (probed.lookupError) {
    if (state.prefs.pendingSync || state.prefs.enrollmentPending) {
      state.pushStatus = { state: state.prefs.enrollmentPending ? "unsynced" : "enabled", subscribed: true };
      state.pushSync = { status: "error", error: probed.lookupError };
    } else {
      state.pushStatus = { state: probed.state, subscribed: false };
    }
  } else {
    state.pushStatus = probed;
    if (state.prefs.pendingSync || state.prefs.enrollmentPending) {
      state.prefs = { ...state.prefs, pendingSync: false, enrollmentPending: false };
      persistPrefs();
    }
  }
  renderPushButton();
  renderSseStatus();
  renderApprovalBadges();
  applyRoute({ refresh: false });
  if (document.visibilityState === "visible") {
    startLive({ refresh: true });
  } else {
    state.sseStatus = "closed";
    renderSseStatus();
  }
}

boot();
