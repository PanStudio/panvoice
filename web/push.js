import { getPushKey, subscribePushOnServer } from "./api.js";

function urlBase64ToUint8Array(base64String) {
  const padding = "=".repeat((4 - (base64String.length % 4)) % 4);
  const base64 = (base64String + padding).replace(/-/g, "+").replace(/_/g, "/");
  const raw = atob(base64);
  const out = new Uint8Array(raw.length);
  for (let i = 0; i < raw.length; i += 1) {
    out[i] = raw.charCodeAt(i);
  }
  return out;
}

export function isIosDevice() {
  const ua = navigator.userAgent || "";
  return /iPad|iPhone|iPod/.test(ua) || (navigator.platform === "MacIntel" && navigator.maxTouchPoints > 1);
}

export function isStandaloneMode() {
  return (
    window.matchMedia?.("(display-mode: standalone)")?.matches ||
    window.navigator.standalone === true
  );
}

let swRegistrationPromise = null;

export function registerServiceWorker() {
  if (!("serviceWorker" in navigator)) return Promise.resolve(null);
  if (!swRegistrationPromise) {
    swRegistrationPromise = navigator.serviceWorker
      .register("/sw.js", { scope: "/" })
      .catch(() => null);
  }
  return swRegistrationPromise;
}

export async function getPushStatus() {
  const iosNeedsInstall = isIosDevice() && !isStandaloneMode();
  if (!("serviceWorker" in navigator) || !("PushManager" in window) || !("Notification" in window)) {
    return {
      state: iosNeedsInstall ? "ios-install" : "unsupported",
      subscribed: false,
    };
  }
  if (Notification.permission === "denied") {
    return { state: "denied", subscribed: false };
  }
  try {
    const reg = await registerServiceWorker();
    const sub = reg ? await reg.pushManager.getSubscription() : null;
    if (sub && Notification.permission === "granted") {
      return { state: "enabled", subscribed: true };
    }
  } catch {
    // Ignore probe failure and treat as off.
  }
  return { state: "off", subscribed: false };
}

export async function enablePush() {
  if (!("serviceWorker" in navigator) || !("PushManager" in window) || !("Notification" in window)) {
    if (isIosDevice() && !isStandaloneMode()) {
      throw new Error("Add PanVoice to your Home Screen first to enable iOS alerts.");
    }
    throw new Error("Web Push is not supported in this browser.");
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

  let sub = await reg.pushManager.getSubscription();
  if (!sub) {
    sub = await reg.pushManager.subscribe({
      userVisibleOnly: true,
      applicationServerKey: urlBase64ToUint8Array(vapidKey),
    });
  }

  await subscribePushOnServer(sub.toJSON());
  return { state: "enabled", subscribed: true };
}
