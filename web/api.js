export class ApiError extends Error {
  constructor(message, status) {
    super(message);
    this.name = "ApiError";
    this.status = status;
  }
}

async function readErrorMessage(res) {
  const ct = res.headers.get("content-type") || "";
  try {
    if (ct.includes("application/json")) {
      const body = await res.json();
      if (typeof body === "string") return body;
      if (typeof body?.detail === "string") return body.detail;
      if (Array.isArray(body?.detail)) return body.detail.map((d) => d.msg || JSON.stringify(d)).join("; ");
      if (typeof body?.message === "string") return body.message;
      if (typeof body?.error === "string") return body.error;
    } else {
      const text = (await res.text()).trim();
      if (text) return text;
    }
  } catch {
    // Fall back to HTTP status text below.
  }
  return res.statusText || `HTTP ${res.status}`;
}

export async function requestJson(url, options = {}) {
  const headers = { ...options.headers };
  let { body } = options;
  if (body !== undefined && typeof body !== "string") {
    headers["Content-Type"] = "application/json";
    body = JSON.stringify(body);
  }
  const res = await fetch(url, { ...options, headers, body });
  if (!res.ok) throw new ApiError(await readErrorMessage(res), res.status);
  if (res.status === 204) return null;
  if ((res.headers.get("content-type") || "").includes("application/json")) return res.json();
  return (await res.text()) || null;
}

export function sessionHost(session) {
  if (!session) return null;
  if ("ssh_host" in session) return session.ssh_host || null;
  const h = session.host;
  return !h || h === "local" || h === "localhost" ? null : h;
}

export const listSessions = () => requestJson("/api/sessions").then((d) => (Array.isArray(d?.sessions) ? d.sessions : []));
export const watchSession = (session, host = null) =>
  requestJson("/api/watch", { method: "POST", body: host ? { session, host } : { session } });
export const forgetSession = (session, host = null) =>
  requestJson(`/api/watch?session=${encodeURIComponent(session)}${host ? `&host=${encodeURIComponent(host)}` : ""}`, { method: "DELETE" });
export const sayToSession = (session, text, host = null) =>
  requestJson(`/api/sessions/${encodeURIComponent(session)}/say${host ? `?host=${encodeURIComponent(host)}` : ""}`, {
    method: "POST",
    body: { text },
  });
export const endSession = (session) => requestJson(`/api/agents/sessions/${encodeURIComponent(session)}`, { method: "DELETE" });
export const decideApproval = (requestId, allow) =>
  requestJson(`/api/approvals/${encodeURIComponent(requestId)}`, { method: "POST", body: { allow: Boolean(allow) } });
export const replyQuestion = (requestId, answers) =>
  requestJson(`/api/questions/${encodeURIComponent(requestId)}`, { method: "POST", body: { answers } });
export const postOffer = ({ sdp, type, pc_id, session, host }) =>
  requestJson("/api/offer", {
    method: "POST",
    body: { sdp, type, ...(pc_id && { pc_id }), ...(session && { session }), ...(host && { host }) },
  });
export const patchOffer = (pcId, candidates) =>
  requestJson("/api/offer", { method: "PATCH", body: { pc_id: pcId, candidates } });
export const deleteOffer = (pcId) =>
  fetch(`/api/offer?pc_id=${encodeURIComponent(pcId)}`, { method: "DELETE", keepalive: true }).catch(() => {});
export const getPushKey = () => requestJson("/api/push/key").then((d) => String(d?.publicKey || "").trim());
export const subscribePushOnServer = (subscription) =>
  requestJson("/api/push/subscribe", { method: "POST", body: { subscription } });

const EVENT_TYPES = new Set([
  "said",
  "phase",
  "approval",
  "approval_closed",
  "question",
  "question_closed",
  "run_event",
  "page",
  "watched",
  "manifest",
  "closed",
]);

export function normalizeEvent(raw) {
  if (!raw || typeof raw !== "object" || !EVENT_TYPES.has(raw.type)) return null;
  const ev = { ...raw, session: raw.session || "", ts: typeof raw.ts === "number" ? raw.ts : Date.now() };
  if (ev.type === "said") {
    ev.text = ev.text ?? "";
    ev.kind = ev.kind || "response";
  } else if (ev.type === "approval") {
    ev.tool = ev.tool || "tool";
    ev.consequence = Array.isArray(ev.consequence) ? ev.consequence : [];
    ev.voice_approvable = Boolean(ev.voice_approvable);
  } else if (ev.type === "question") {
    ev.questions = Array.isArray(ev.questions) ? ev.questions : [];
  } else if (ev.type === "watched" || ev.type === "manifest") {
    ev.commands = Array.isArray(ev.commands) ? ev.commands : [];
  } else if (ev.type === "closed") {
    ev.reason = ev.reason || "line closed";
  }
  return ev;
}

export function connectEvents({ onEvent, onStatus }) {
  if (typeof EventSource === "undefined") {
    onStatus?.("error");
    return () => {};
  }
  onStatus?.("connecting");
  const es = new EventSource("/api/events");
  es.onopen = () => onStatus?.("open");
  es.onerror = () => onStatus?.(es.readyState === EventSource.CLOSED ? "error" : "connecting");
  es.onmessage = (msg) => {
    if (!msg.data) return;
    try {
      const ev = normalizeEvent(JSON.parse(msg.data));
      if (ev) onEvent?.(ev);
    } catch {
      // Ignore non-JSON keepalive frames.
    }
  };
  return () => es.close();
}
