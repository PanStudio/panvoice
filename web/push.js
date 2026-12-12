import { getPushKey, subscribePushOnServer } from "./api.js";

function urlBase64ToUint8Array(base64String) {
  const padded = base64String + "=".repeat((4 - (base64String.length % 4)) % 4);
  const raw = atob(padded.replace(/-/g, "+").replace(/_/g, "/"));
  return Uint8Array.from(raw, (ch) => ch.charCodeAt(0));
}

function isPushSupported() {
  return "serviceWorker" in navigator && "PushManager" in window && "Notification" in window;
}

function iosNeedsInstall() {
  const ua = navigator.userAgent || "";
  const isIos =
    /iPad|iPhone|iPod/.test(ua) || (navigator.platform === "MacIntel" && navigator.maxTouchPoints > 1);
  const standalone =
    window.matchMedia?.("(display-mode: standalone)")?.matches || window.navigator.standalone === true;
  return isIos && !standalone;
}

let swRegistrationPromise = null;

export function registerServiceWorker() {
  if (!("serviceWorker" in navigator)) return Promise.resolve(null);
  swRegistrationPromise ??= navigator.serviceWorker
    .register("/sw.js", { scope: "/" })
    .catch(() => null);
  return swRegistrationPromise;
}

export async function getPushStatus() {
  if (!isPushSupported()) {
    return { state: iosNeedsInstall() ? "ios-install" : "unsupported", subscribed: false };
  }
  if (Notification.permission === "denied") {
    return { state: "denied", subscribed: false };
  }
  try {
    const reg = await registerServiceWorker();
    const sub = await reg?.pushManager.getSubscription();
    if (sub && Notification.permission === "granted") {
      return { state: "enabled", subscribed: true };
    }
  } catch {
    // Ignore probe failure and treat as off.
  }
  return { state: "off", subscribed: false };
}

export async function enablePush(panvoicePrefs = null) {
  if (!isPushSupported()) {
    throw new Error(
      iosNeedsInstall()
        ? "Add PanVoice to your Home Screen first to enable iOS alerts."
        : "Web Push is not supported in this browser."
    );
  }

  const permission = await Notification.requestPermission();
  if (permission !== "granted") {
    throw new Error(
      permission === "denied"
        ? "Notifications are blocked in browser settings."
        : "Notification permission was dismissed."
    );
  }

  const reg = (await registerServiceWorker()) || (await navigator.serviceWorker.ready);
  if (!reg) throw new Error("Service worker failed to register.");

  const vapidKey = await getPushKey();
  if (!vapidKey) throw new Error("Daemon returned an empty VAPID public key.");

  const sub =
    (await reg.pushManager.getSubscription()) ||
    (await reg.pushManager.subscribe({
      userVisibleOnly: true,
      applicationServerKey: urlBase64ToUint8Array(vapidKey),
    }));

  const payload = panvoicePrefs ? { ...sub.toJSON(), panvoice: panvoicePrefs } : sub.toJSON();
  await subscribePushOnServer(payload);
  return { state: "enabled", subscribed: true };
}

export async function syncPushPrefs(panvoicePrefs) {
  if (!isPushSupported() || Notification.permission !== "granted") {
    return { synced: false, subscribed: false };
  }
  const reg = await registerServiceWorker();
  const sub = await reg?.pushManager.getSubscription();
  if (!sub) {
    return { synced: false, subscribed: false };
  }
  await subscribePushOnServer({ ...sub.toJSON(), panvoice: panvoicePrefs });
  return { synced: true, subscribed: true };
}
