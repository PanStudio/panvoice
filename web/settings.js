// Per-device notification & battery preferences, plus the Settings view.

export const PUSH_KINDS = [
  { id: "approval", label: "Approvals", help: "Tool approval requests waiting on your decision." },
  { id: "question", label: "Questions", help: "Questions an agent asks you." },
  { id: "page", label: "Pages", help: "When an agent pages you for attention." },
  { id: "run.completed", label: "Run finished", help: "Quiet updates when a background run completes." },
  { id: "run.failed", label: "Run failed", help: "Alerts when a background run fails." },
];

const VALID_KINDS = new Set(PUSH_KINDS.map((k) => k.id));
const STORAGE_KEY = "panvoice.device.prefs.v1";

export function defaultPrefs() {
  return { silent: false, batteryFriendly: false, disabled: [], pendingSync: false, enrollmentPending: false };
}

function normalizePrefs(raw) {
  if (!raw || typeof raw !== "object") return defaultPrefs();
  const seen = new Set();
  const disabled = [];
  if (Array.isArray(raw.disabled)) {
    for (const kind of raw.disabled) {
      if (typeof kind === "string" && VALID_KINDS.has(kind) && !seen.has(kind)) {
        seen.add(kind);
        disabled.push(kind);
      }
    }
  }
  return {
    silent: Boolean(raw.silent),
    batteryFriendly: Boolean(raw.batteryFriendly),
    disabled,
    pendingSync: Boolean(raw.pendingSync),
    enrollmentPending: Boolean(raw.enrollmentPending),
  };
}

export function loadDevicePrefs() {
  try {
    const raw = window.localStorage.getItem(STORAGE_KEY);
    if (!raw) return { prefs: defaultPrefs(), storageOk: true };
    return { prefs: normalizePrefs(JSON.parse(raw)), storageOk: true };
  } catch {
    return { prefs: defaultPrefs(), storageOk: false };
  }
}

export function saveDevicePrefs(prefs) {
  const clean = normalizePrefs(prefs);
  try {
    window.localStorage.setItem(STORAGE_KEY, JSON.stringify(clean));
    return true;
  } catch {
    return false;
  }
}

export function toServerPushPrefs(prefs) {
  const clean = normalizePrefs(prefs);
  return { silent: clean.silent, disabled: clean.disabled };
}

const HTML_ESC = { "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" };
const esc = (text) => String(text ?? "").replace(/[&<>"']/g, (ch) => HTML_ESC[ch]);

function switchRow({ id, attr, checked, label, help }) {
  return `
    <div class="setting-row">
      <div class="setting-copy">
        <label class="setting-label" for="${id}">${esc(label)}</label>
        <p class="setting-help">${esc(help)}</p>
      </div>
      <button type="button" id="${id}" class="switch-btn" role="switch" aria-checked="${checked}" ${attr}>
        <span class="switch-thumb" aria-hidden="true"></span>
      </button>
    </div>`;
}

export function renderSettings(
  container,
  {
    getPrefs,
    getStorageOk,
    getPushStatus,
    getSyncState,
    getSessions,
    getSessionInfo,
    onToggleSilent,
    onToggleBattery,
    onToggleKind,
    onRetrySync,
    onRefreshSessions,
    onWatch,
    onUnwatch,
  }
) {
  container.addEventListener("click", (event) => {
    const btn = event.target.closest("button");
    if (!btn) return;
    const d = btn.dataset;
    if ("toggleSilent" in d) onToggleSilent();
    else if ("toggleBattery" in d) onToggleBattery();
    else if (d.toggleKind) onToggleKind(d.toggleKind);
    else if ("retryPushSync" in d) onRetrySync();
    else if ("settingsRefreshSessions" in d) onRefreshSessions();
    else if (d.settingsWatch) onWatch(d.settingsWatch, d.host || null);
    else if (d.settingsUnwatch) onUnwatch(d.settingsUnwatch, d.host || null);
  });

  function syncBannerHtml(pushStatus, syncState, storageOk) {
    const parts = [];
    if (!storageOk) {
      parts.push(`<div class="inline-error" data-storage-warning>Browser storage is unavailable; device settings apply until reload.</div>`);
    }
    if (syncState.status === "syncing") {
      parts.push(`<div class="micro-status" data-push-sync-status="syncing">Syncing push preferences to this device…</div>`);
    } else if (syncState.status === "error" || syncState.status === "unsynced") {
      const detail = syncState.error || "Push preferences have not synced to the daemon yet.";
      const prefix = storageOk ? "Saved locally, not synced" : "Not synced";
      parts.push(
        `<div class="inline-error setting-sync-error" data-push-sync-status="${esc(syncState.status)}">
          <span>${prefix}: ${esc(detail)}</span>
          <button type="button" class="ghost-btn" data-retry-push-sync>Retry</button>
        </div>`
      );
    } else if (syncState.status === "synced") {
      parts.push(`<div class="micro-status" data-push-sync-status="synced">Push preferences synced for this device.</div>`);
    } else if (pushStatus?.subscribed) {
      parts.push(`<div class="micro-status" data-push-sync-status="unknown">Push alerts are active on this browser. Changes sync automatically when updated.</div>`);
    } else {
      const localCopy = storageOk
        ? "Saved on this device. Tap Alerts above to enable and sync push notifications."
        : "Applies until reload. Tap Alerts above to enable and sync push notifications.";
      parts.push(`<div class="micro-status" data-push-sync-status="local">${localCopy}</div>`);
    }
    return parts.join("");
  }

  function watchedRowsHtml() {
    const { sessions, error } = getSessions();
    const errHtml = error ? `<div class="inline-error">${esc(error)}</div>` : "";
    if (!sessions.length) {
      return `${errHtml}<div class="empty-card">No sessions reported by the daemon.</div>`;
    }
    const items = sessions
      .map((s) => {
        const info = getSessionInfo(s);
        const hostAttr = info.host ? ` data-host="${esc(info.host)}"` : "";
        const statusText = info.watched ? (info.callable ? "Watching" : "Closed · watched") : "Not watched";
        const actionBtn = info.watched
          ? `<button type="button" class="action-btn action-btn-end" data-settings-unwatch="${esc(s.id)}"${hostAttr} ${info.busy ? "disabled" : ""}>${info.busy ? "…" : "Stop watching"}</button>`
          : `<button type="button" class="action-btn" data-settings-watch="${esc(s.id)}"${hostAttr} ${info.busy ? "disabled" : ""}>${info.busy ? "…" : "Watch"}</button>`;
        return `
          <div class="setting-session-row">
            <div class="setting-copy">
              <div class="setting-label">${esc(info.label)}</div>
              <div class="session-meta">
                <span>${esc(s.id)}</span>
                ${info.displayHost ? `<span>· ${esc(info.displayHost)}</span>` : ""}
                <span>· ${esc(statusText)}</span>
              </div>
              ${info.error ? `<div class="inline-error">${esc(info.error)}</div>` : ""}
            </div>
            <div class="setting-session-action">${actionBtn}</div>
          </div>`;
      })
      .join("");
    return `${errHtml}<div class="card setting-list">${items}</div>`;
  }

  function render() {
    const prefs = getPrefs();
    const disabledSet = new Set(prefs.disabled);
    const pushStatus = getPushStatus();
    const syncState = getSyncState();
    const storageOk = getStorageOk();

    container.innerHTML = `
      <div class="section" data-settings-group="device">
        <div class="section-head">
          <h2 class="section-title">This device</h2>
          <span class="scope-pill">Local</span>
        </div>
        <div class="card setting-list">
          ${switchRow({
            id: "setting-silent",
            attr: "data-toggle-silent",
            checked: prefs.silent,
            label: "Silent mode",
            help: "Requests no sound or vibration for visible push notifications on this device. Does not mute voice calls.",
          })}
          ${switchRow({
            id: "setting-battery",
            attr: "data-toggle-battery",
            checked: prefs.batteryFriendly,
            label: "Battery-friendly mode",
            help: "Stops the 15-second foreground session refresh timer. Keeps live updates, manual Refresh, and refresh on open or resume.",
          })}
        </div>
        <div class="card setting-list">
          <div class="setting-subhead">Push notification types</div>
          ${PUSH_KINDS.map((k) =>
            switchRow({
              id: `setting-kind-${k.id.replace(".", "-")}`,
              attr: `data-toggle-kind="${esc(k.id)}"`,
              checked: !disabledSet.has(k.id),
              label: k.label,
              help: k.help,
            })
          ).join("")}
        </div>
        ${syncBannerHtml(pushStatus, syncState, storageOk)}
      </div>

      <div class="section" data-settings-group="daemon">
        <div class="section-head">
          <div class="section-head-left">
            <h2 class="section-title">Watched sessions</h2>
            <span class="scope-pill">Shared on daemon</span>
          </div>
          <button type="button" class="ghost-btn" data-settings-refresh-sessions>Refresh</button>
        </div>
        <p class="voice-note">Applies to every device on this daemon. Stopping a watch disconnects notifications and inbox tracking without ending the agent session.</p>
        ${watchedRowsHtml()}
      </div>
    `;
  }

  return { render };
}
