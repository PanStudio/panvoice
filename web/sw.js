const CACHE_NAME = "panvoice-shell-v3";
const SHELL_ASSETS = [
  "/",
  "/index.html",
  "/styles.css",
  "/app.js",
  "/start.js",
  "/api.js",
  "/call.js",
  "/push.js",
  "/manifest.webmanifest",
  "/icons/icon.svg",
  "/icons/icon-192.png",
  "/icons/icon-512.png",
];

self.addEventListener("install", (event) => {
  event.waitUntil(
    caches
      .open(CACHE_NAME)
      .then((cache) => cache.addAll(SHELL_ASSETS))
      .catch(() => {})
      .then(() => self.skipWaiting())
  );
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) =>
        Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k)))
      )
      .then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", (event) => {
  const req = event.request;
  if (req.method !== "GET") return;
  const url = new URL(req.url);
  if (url.origin !== self.location.origin) return;
  if (url.pathname.startsWith("/api/")) return;

  event.respondWith(
    fetch(req)
      .then((res) => {
        if (res.ok) {
          const copy = res.clone();
          caches.open(CACHE_NAME).then((cache) => cache.put(req, copy)).catch(() => {});
        }
        return res;
      })
      .catch(() => caches.match(req))
  );
});

self.addEventListener("push", (event) => {
  let payload = {};
  if (event.data) {
    try {
      payload = event.data.json();
    } catch {
      payload = { reason: event.data.text() };
    }
  }

  const raw = payload?.data && typeof payload.data === "object" ? payload.data : payload;
  const kind = raw.kind || (raw.request_id || raw.requestId ? "approval" : "alert");
  const data = {
    kind,
    session: raw.session || raw.session_id || "",
    host: raw.host || null,
    request_id: raw.request_id || raw.requestId || "",
    tool: raw.tool || "",
    action_class: raw.action_class || raw.actionClass || "",
    reason: raw.reason || "",
    question: raw.question || "",
    summary: raw.summary || "",
    run_id: raw.run_id || raw.runId || "",
    voice_approvable: Boolean(raw.voice_approvable ?? raw.voiceApprovable ?? false),
  };

  let title;
  let body;
  let tag;
  let silent = Boolean(raw.quiet);
  let requireInteraction = true;
  let renotify = true;
  const actions = [
    { action: "call", title: "Call" },
    { action: "reply", title: "Reply" },
  ];

  if (kind === "question") {
    title = payload.title || "Panos has a question";
    body = payload.body || data.question || "Open PanVoice to reply.";
    tag = data.request_id ? `question-${data.request_id}` : "panvoice-question";
  } else if (kind === "run.completed" || kind === "run.failed") {
    title = payload.title || (kind === "run.failed" ? "Panos · Run failed" : "Panos · Run finished");
    body = payload.body || data.summary || "Session run update.";
    tag = data.run_id ? `run-${data.run_id}` : `run-${data.session || "update"}`;
    silent = true;
    requireInteraction = false;
    renotify = false;
  } else {
    title = payload.title || (data.tool ? `Panos · ${data.tool}` : "Panos needs a decision");
    body = payload.body || data.reason || "Open PanVoice to respond.";
    tag = data.request_id ? `approval-${data.request_id}` : "panvoice-alert";
    if (data.request_id) {
      actions.push({ action: "approve", title: "Approve" });
    }
  }

  event.waitUntil(
    self.registration.showNotification(title, {
      body,
      icon: "/icons/icon-192.png",
      badge: "/icons/icon-192.png",
      tag,
      silent,
      renotify,
      requireInteraction,
      data,
      actions,
    })
  );
});

async function focusOrOpen(hashPath) {
  const targetUrl = new URL(hashPath, self.location.origin).href;
  const windowClients = await self.clients.matchAll({
    type: "window",
    includeUncontrolled: true,
  });

  for (const client of windowClients) {
    if (new URL(client.url).origin === self.location.origin) {
      client.postMessage({ type: "navigate", hash: hashPath.replace(/^\//, "") });
      if ("focus" in client) {
        try {
          await client.focus();
          return;
        } catch {
          // Fall through to openWindow if focus fails.
        }
      }
    }
  }

  if (self.clients.openWindow) {
    await self.clients.openWindow(targetUrl);
  }
}

async function notifyClients(message) {
  const windowClients = await self.clients.matchAll({
    type: "window",
    includeUncontrolled: true,
  });
  for (const client of windowClients) {
    client.postMessage(message);
  }
}

self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  const data = event.notification.data || {};
  const action = event.action || "";

  const params = new URLSearchParams();
  if (data.session) params.set("session", data.session);
  if (data.host) params.set("host", data.host);
  const qs = params.toString();
  const suffix = qs ? `?${qs}` : "";

  if (action === "approve" && data.request_id) {
    event.waitUntil(
      fetch(`/api/approvals/${encodeURIComponent(data.request_id)}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ allow: true }),
      })
        .then((res) => {
          if (!res.ok) throw new Error(`HTTP ${res.status}`);
          return notifyClients({
            type: "approval_decided",
            request_id: data.request_id,
            allow: true,
          });
        })
        .catch(() => focusOrOpen(data.session ? `/#thread${suffix}` : "/#inbox"))
    );
    return;
  }

  if (action === "call") {
    event.waitUntil(focusOrOpen(`/#call${suffix}`));
    return;
  }

  if (action === "reply") {
    event.waitUntil(focusOrOpen(data.session ? `/#thread${suffix}` : "/#inbox"));
    return;
  }

  event.waitUntil(focusOrOpen(data.session ? `/#thread${suffix}` : "/#inbox"));
});
