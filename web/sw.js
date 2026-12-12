const CACHE_NAME = "panvoice-shell-v7";
const SHELL_ASSETS = [
  "/",
  "/index.html",
  "/assets/styles.css",
  "/assets/app.js",
  "/assets/start.js",
  "/assets/voices.js",
  "/assets/settings.js",
  "/assets/api.js",
  "/assets/call.js",
  "/assets/push.js",
  "/manifest.webmanifest",
  "/icons/icon.svg",
  "/icons/icon-192.png",
  "/icons/icon-512.png",
];

self.addEventListener("install", (event) => {
  const requests = SHELL_ASSETS.map((url) => new Request(url, { cache: "reload" }));
  event.waitUntil(
    caches.open(CACHE_NAME).then((c) => c.addAll(requests)).catch(() => {}).then(() => self.skipWaiting())
  );
});

self.addEventListener("activate", (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) => Promise.all(keys.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))))
      .then(() => self.clients.claim())
  );
});

self.addEventListener("fetch", (event) => {
  const { request } = event;
  if (request.method !== "GET") return;
  const url = new URL(request.url);
  if (url.origin !== self.location.origin || url.pathname.startsWith("/api/")) return;
  event.respondWith(
    fetch(request)
      .then((res) => {
        if (res.ok) caches.open(CACHE_NAME).then((c) => c.put(request, res.clone())).catch(() => {});
        return res;
      })
      .catch(() => caches.match(request))
  );
});

self.addEventListener("push", (event) => {
  let raw = {};
  if (event.data) {
    try {
      raw = event.data.json();
    } catch {
      raw = { reason: event.data.text() };
    }
  }
  const kind = raw.kind || (raw.request_id ? "approval" : "alert");
  const data = {
    kind,
    session: raw.session || "",
    host: raw.host || null,
    request_id: raw.request_id || "",
    tool: raw.tool || "",
    action_class: raw.action_class || "",
    reason: raw.reason || "",
    question: raw.question || "",
    summary: raw.summary || "",
    run_id: raw.run_id || "",
    voice_approvable: Boolean(raw.voice_approvable),
  };
  // A page buzzes unless low, and a high one stays on the lock screen until handled.
  const isPage = kind === "page";

  const actions = [
    { action: "call", title: "Call" },
    { action: "reply", title: "Reply" },
  ];
  const isRun = kind === "run.completed" || kind === "run.failed";
  let title;
  let body;
  let tag;
  if (isPage) {
    title = "Panos";
    body = raw.text || "Panos wants a word.";
    tag = `page-${raw.page_id || data.session}`;
  } else if (kind === "question") {
    title = "Question for you";
    body = data.question || "Open PanVoice to reply.";
    tag = data.request_id ? `question-${data.request_id}` : "panvoice-question";
  } else if (isRun) {
    title = kind === "run.failed" ? "Run failed" : "Run finished";
    body = data.summary || "Session run update.";
    tag = data.run_id ? `run-${data.run_id}` : `run-${data.session || "update"}`;
  } else {
    title = data.tool ? `Approve ${data.tool}?` : "Approval needed";
    body = data.reason || "Open PanVoice to respond.";
    tag = data.request_id ? `approval-${data.request_id}` : "panvoice-alert";
    if (data.request_id) actions.push({ action: "approve", title: "Approve" });
  }

  event.waitUntil(
    self.registration.showNotification(title, {
      body,
      icon: "/icons/icon-192.png",
      badge: "/icons/icon-192.png",
      tag,
      silent: isRun || Boolean(raw.quiet),
      renotify: !isRun,
      requireInteraction: isPage ? raw.urgency === "high" : !isRun,
      data,
      actions,
    })
  );
});

const windowClients = () => self.clients.matchAll({ type: "window", includeUncontrolled: true });

async function focusOrOpen(hashPath) {
  for (const client of await windowClients()) {
    if (new URL(client.url).origin !== self.location.origin) continue;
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
  await self.clients.openWindow?.(new URL(hashPath, self.location.origin).href);
}

self.addEventListener("notificationclick", (event) => {
  event.notification.close();
  const data = event.notification.data || {};
  const params = new URLSearchParams();
  if (data.session) params.set("session", data.session);
  if (data.host) params.set("host", data.host);
  const suffix = params.toString() ? `?${params}` : "";
  const threadOrInbox = data.session ? `/#thread${suffix}` : "/#inbox";

  if (event.action === "approve" && data.request_id) {
    event.waitUntil(
      fetch(`/api/approvals/${encodeURIComponent(data.request_id)}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ allow: true }),
      })
        .then(async (res) => {
          if (!res.ok) throw new Error(`HTTP ${res.status}`);
          const msg = { type: "approval_decided", request_id: data.request_id, allow: true };
          for (const client of await windowClients()) client.postMessage(msg);
        })
        .catch(() => focusOrOpen(threadOrInbox))
    );
    return;
  }

  // Tapping a page calls back: the call's first line is the page.
  const call = event.action === "call" || (data.kind === "page" && !event.action);
  event.waitUntil(focusOrOpen(call ? `/#call${suffix}` : threadOrInbox));
});
