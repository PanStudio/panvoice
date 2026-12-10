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
      if (Array.isArray(body?.detail)) {
        return body.detail.map((d) => d.msg || JSON.stringify(d)).join("; ");
      }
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

async function requestJson(url, options = {}) {
  const headers = { ...(options.headers || {}) };
  let body = options.body;
  if (body !== undefined && typeof body !== "string") {
    headers["Content-Type"] = "application/json";
    body = JSON.stringify(body);
  }
  const res = await fetch(url, { ...options, headers, body });
  if (!res.ok) {
    throw new ApiError(await readErrorMessage(res), res.status);
  }
  if (res.status === 204) return null;
  const ct = res.headers.get("content-type") || "";
  if (ct.includes("application/json")) return res.json();
  const text = await res.text();
  return text || null;
}

export function sessionHost(session) {
  if (!session) return null;
  if ("ssh_host" in session) return session.ssh_host || null;
  if ("remote_host" in session) return session.remote_host || null;
  if ("target_host" in session) return session.target_host || null;
  if (session.local === true) return null;
  const h = session.host;
  if (!h || h === "local" || h === "localhost") return null;
  return h;
}

export async function listSessions() {
  const data = await requestJson("/api/sessions");
  if (Array.isArray(data)) return data;
  if (Array.isArray(data?.sessions)) return data.sessions;
  return [];
}

export async function watchSession(session, host = null) {
  const payload = host ? { session, host } : { session };
  return requestJson("/api/watch", { method: "POST", body: payload });
}

export async function sayToSession(session, text, host = null) {
  const qs = host ? `?host=${encodeURIComponent(host)}` : "";
  return requestJson(`/api/sessions/${encodeURIComponent(session)}/say${qs}`, {
    method: "POST",
    body: { text },
  });
}

export async function decideApproval(requestId, allow) {
  return requestJson(`/api/approvals/${encodeURIComponent(requestId)}`, {
    method: "POST",
    body: { allow: Boolean(allow) },
  });
}

export async function replyQuestion(requestId, answers) {
  return requestJson(`/api/questions/${encodeURIComponent(requestId)}`, {
    method: "POST",
    body: { answers },
  });
}

export async function postOffer({ sdp, type, pc_id, session, host }) {
  const payload = { sdp, type };
  if (pc_id) payload.pc_id = pc_id;
  if (session) payload.session = session;
  if (host) payload.host = host;
  return requestJson("/api/offer", { method: "POST", body: payload });
}

export async function patchOffer(pcId, candidates) {
  return requestJson("/api/offer", {
    method: "PATCH",
    body: { pc_id: pcId, candidates },
  });
}

export async function getPushKey() {
  const res = await fetch("/api/push/key");
  if (!res.ok) {
    throw new ApiError(await readErrorMessage(res), res.status);
  }
  const ct = res.headers.get("content-type") || "";
  if (ct.includes("application/json")) {
    const data = await res.json();
    if (typeof data === "string") return data.trim();
    return String(
      data?.publicKey || data?.public_key || data?.key || data?.vapidPublicKey || ""
    ).trim();
  }
  return (await res.text()).trim();
}

export async function subscribePushOnServer(subscription) {
  return requestJson("/api/push/subscribe", {
    method: "POST",
    body: { subscription },
  });
}

export function normalizeEvent(raw, fallbackType = null) {
  if (!raw || typeof raw !== "object") return null;
  const type = raw.type || fallbackType;
  if (!type) return null;
  const session = raw.session || raw.session_id || "";
  const ts = typeof raw.ts === "number" ? raw.ts : Date.now();

  if (type === "said") {
    return {
      type: "said",
      session,
      text: raw.text ?? "",
      kind: raw.kind || "response",
      ts,
    };
  }
  if (type === "phase") {
    return {
      type: "phase",
      session,
      phase: raw.phase ?? "",
      ts,
    };
  }
  if (type === "approval") {
    const a = raw.approval && typeof raw.approval === "object" ? raw.approval : raw;
    const consequence = Array.isArray(a.consequence)
      ? a.consequence
      : Array.isArray(raw.consequence)
        ? raw.consequence
        : [];
    const voiceOk = raw.voice_approvable ?? raw.voiceApprovable ?? a.voice_approvable ?? false;
    return {
      type: "approval",
      session,
      request_id: a.request_id || a.requestId || raw.request_id || raw.requestId || "",
      tool: a.tool || raw.tool || "tool",
      action_class: a.action_class || a.actionClass || raw.action_class || "",
      reason: a.reason || raw.reason || "",
      consequence,
      voice_approvable: Boolean(voiceOk),
      ts,
    };
  }
  if (type === "approval_closed") {
    return {
      type: "approval_closed",
      session,
      request_id: raw.request_id || raw.requestId || "",
      status: raw.status || "closed",
      ts,
    };
  }
  if (type === "question") {
    return {
      type: "question",
      session,
      host: raw.host || null,
      request_id: raw.request_id || raw.requestId || "",
      questions: Array.isArray(raw.questions) ? raw.questions : [],
      ts,
    };
  }
  if (type === "question_closed") {
    return {
      type: "question_closed",
      session,
      request_id: raw.request_id || raw.requestId || "",
      status: raw.status || "closed",
      ts,
    };
  }
  if (type === "run_event") {
    return {
      type: "run_event",
      session,
      host: raw.host || null,
      kind: raw.kind || "",
      payload: raw.payload && typeof raw.payload === "object" ? raw.payload : {},
      summary: raw.summary || raw.kind || "Run update",
      ts,
    };
  }
  if (type === "watched") {
    return {
      type: "watched",
      session,
      host: raw.host || null,
      role: raw.role || "",
      commands: Array.isArray(raw.commands) ? raw.commands : [],
      watched_at: typeof raw.watched_at === "number" ? raw.watched_at : Date.now() / 1000,
      ts,
    };
  }
  if (type === "manifest") {
    return {
      type: "manifest",
      session,
      host: raw.host || null,
      role: raw.role || "",
      commands: Array.isArray(raw.commands) ? raw.commands : [],
      ts,
    };
  }
  if (type === "closed") {
    return {
      type: "closed",
      session,
      reason: raw.reason || "line closed",
      ts,
    };
  }
  return null;
}

export function connectEvents({ onEvent, onStatus }) {
  if (typeof EventSource === "undefined") {
    onStatus?.("error");
    return () => {};
  }

  onStatus?.("connecting");
  const es = new EventSource("/api/events");

  const handleMessage = (fallbackType) => (msg) => {
    if (!msg.data) return;
    try {
      const parsed = JSON.parse(msg.data);
      const ev = normalizeEvent(parsed, fallbackType);
      if (ev) onEvent?.(ev);
    } catch {
      // Ignore non-JSON keepalive comments or frames.
    }
  };

  es.onopen = () => onStatus?.("open");
  es.onerror = () => {
    onStatus?.(es.readyState === EventSource.CLOSED ? "error" : "connecting");
  };
  es.onmessage = handleMessage(null);

  for (const name of [
    "said",
    "phase",
    "approval",
    "approval_closed",
    "question",
    "question_closed",
    "run_event",
    "watched",
    "manifest",
    "closed",
  ]) {
    es.addEventListener(name, handleMessage(name));
  }

  return () => es.close();
}
