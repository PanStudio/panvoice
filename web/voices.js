import { requestJson } from "./api.js";

const ICON_PLAY = `<svg viewBox="0 0 24 24" width="18" height="18" aria-hidden="true"><path d="M8 5.5v13l10.5-6.5L8 5.5Z" fill="currentColor"/></svg>`;
const ICON_STOP = `<svg viewBox="0 0 24 24" width="18" height="18" aria-hidden="true"><rect x="7" y="7" width="10" height="10" rx="1.5" fill="currentColor"/></svg>`;
const ICON_CHECK = `<svg viewBox="0 0 24 24" width="18" height="18" fill="none" aria-hidden="true"><path d="m5 12.5 4.5 4.5L19 7.5" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"/></svg>`;

// The voice selector: one voice per coding agent, kept by the daemon, with a sample of each voice.
// Returns a function that reloads the picks from the daemon.
export function renderVoices(container, showToast) {
  const audio = new Audio();
  let data = null; // { voices: [{ id, label, gender, accent }], agents: { agent: voice }, catalog?: [{ id, name }] }
  let agent = "";
  let playing = "";
  let error = "";

  const catalog = () =>
    Array.isArray(data?.catalog) && data.catalog.length > 0
      ? data.catalog
      : Object.keys(data?.agents || {}).map((id) => ({ id, name: id }));

  const row = (v) => {
    const mine = data.agents[agent] === v.id;
    const others = catalog().filter((a) => a.id !== agent && data.agents[a.id] === v.id).map((a) => `<span class="voice-tag">${a.name}</span>`).join("");
    return `
      <div class="voice-row" ${mine ? "data-selected" : ""}>
        <button type="button" class="icon-btn voice-play" data-play="${v.id}" aria-label="${playing === v.id ? "Stop" : "Play"} ${v.label}">${playing === v.id ? ICON_STOP : ICON_PLAY}</button>
        <button type="button" class="voice-pick" data-voice="${v.id}" aria-pressed="${mine}">
          <span class="voice-name">${v.label}</span>
          <span class="voice-accent">${v.accent}</span>
          <span class="voice-tags">${others}</span>
          <span class="voice-check">${mine ? ICON_CHECK : ""}</span>
        </button>
      </div>`;
  };

  function draw() {
    if (!data) {
      container.innerHTML = error ? `<div class="inline-error">${error}</div>` : `<div class="empty-card">Loading voices…</div>`;
      return;
    }
    const agents = catalog();
    if (!agents.some((a) => a.id === agent)) agent = agents[0]?.id || "";
    const group = (gender, title) => `
      <div class="section">
        <div class="section-head"><h2 class="section-title">${title}</h2></div>
        <div class="card voice-list">${data.voices.filter((v) => v.gender === gender).map(row).join("")}</div>
      </div>`;
    container.innerHTML = `
      <div class="section">
        <div class="section-head"><h2 class="section-title">Voice for</h2></div>
        <div class="segmented" role="tablist">
          ${agents.map((a) => `<button type="button" role="tab" data-agent="${a.id}" aria-selected="${a.id === agent}"><span>${a.name}</span><span class="segmented-sub">${data.agents[a.id]}</span></button>`).join("")}
        </div>
        <p class="voice-note">Each agent answers its calls in its own voice. A new pick speaks from the next call.</p>
      </div>
      ${group("male", "Male")}${group("female", "Female")}`;
  }

  async function load() {
    try {
      data = await requestJson("/api/voice");
      error = "";
    } catch (err) {
      error = err?.message || "Could not load voices.";
    }
    draw();
  }

  async function pick(voice) {
    if (data.agents[agent] === voice) return;
    const target = agent;
    data.agents[target] = voice;
    draw();
    try {
      data = await requestJson("/api/voice", { method: "PUT", body: { agent: target, voice } });
    } catch (err) {
      showToast(err?.message || "Could not save the voice.", "error");
      await load();
    }
    draw();
  }

  function stopPreview() {
    audio.pause();
    if (audio.hasAttribute?.("src")) {
      audio.removeAttribute("src");
      audio.load?.();
    } else if (audio.src) {
      audio.src = "";
    }
    if (playing) {
      playing = "";
      draw();
    }
  }

  function play(voice) {
    const stop = playing === voice;
    stopPreview();
    if (!stop) {
      playing = voice;
      audio.src = `/api/voice/sample?voice=${encodeURIComponent(voice)}`;
      audio.play().catch(() => {
        playing = "";
        showToast("Could not play the sample.", "error");
        draw();
      });
      draw();
    }
  }

  const ended = () => {
    playing = "";
    draw();
  };
  audio.addEventListener("ended", ended);
  audio.addEventListener("error", ended);
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState !== "visible") stopPreview();
  });
  window.addEventListener("pagehide", stopPreview);

  container.addEventListener("click", (event) => {
    const d = event.target.closest("button")?.dataset;
    if (!d || !data) return;
    if (d.agent) {
      agent = d.agent;
      draw();
    } else if (d.play) play(d.play);
    else if (d.voice) pick(d.voice);
  });

  draw();
  return load;
}
