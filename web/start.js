import { requestJson } from "./api.js";

const CHEVRON_SVG = `<svg class="select-chevron" viewBox="0 0 20 20" width="16" height="16" fill="none" aria-hidden="true"><path d="M5 7.5 10 12.5 15 7.5" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" /></svg>`;

function selectBar(id, label, attr, placeholder, wrapAttr = "") {
  return `
    <div class="call-target-bar"${wrapAttr ? ` ${wrapAttr}` : ""}>
      <label class="micro-label" for="${id}">${label}</label>
      <div class="select-wrap">
        <select id="${id}" class="target-select" ${attr} disabled>
          <option value="">${placeholder}</option>
        </select>
        ${CHEVRON_SVG}
      </div>
    </div>`;
}

function formatUpdated(isoOrUnix) {
  if (!isoOrUnix) return "";
  const ms = typeof isoOrUnix === "number" ? isoOrUnix * 1000 : Date.parse(isoOrUnix);
  if (!Number.isFinite(ms)) return "";
  const mins = Math.max(0, Math.round((Date.now() - ms) / 60000));
  if (mins < 1) return "just now";
  if (mins < 60) return `${mins}m ago`;
  const hrs = Math.round(mins / 60);
  return hrs < 48 ? `${hrs}h ago` : `${Math.round(hrs / 24)}d ago`;
}

function fillSelect(select, items, emptyText, toOption) {
  select.innerHTML = "";
  if (items.length === 0) {
    select.innerHTML = `<option value="">${emptyText}</option>`;
    select.disabled = true;
    return;
  }
  for (const item of items) {
    const opt = document.createElement("option");
    const { value, text } = toOption(item);
    opt.value = value;
    opt.textContent = text;
    select.appendChild(opt);
  }
  select.disabled = false;
}

function setBanner(el, message, note = "") {
  el.textContent = [note, message].filter(Boolean).join(" ");
  el.hidden = !el.textContent;
}

export function renderStartSession(container, options) {
  const notifyStart = typeof options === "function" ? options : options?.onStart;
  const onCatalog = typeof options === "object" ? options?.onCatalog : null;
  const onShowLive = typeof options === "object" ? options?.onShowLive : null;
  let destroyed = false;
  let choiceSeq = 0;
  let adapters = [];
  let projectsLoaded = false;
  let pendingRequestId = "";

  const makeRequestId = () =>
    typeof crypto?.randomUUID === "function"
      ? crypto.randomUUID()
      : `pv-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
  const resetRequestId = () => {
    pendingRequestId = "";
  };

  container.innerHTML = `
    <form class="card" data-acp-start-form>
      <div class="section-head">
        <h2 class="section-title">Start agent session</h2>
        <button type="button" class="ghost-btn" data-acp-refresh>Refresh</button>
      </div>
      ${selectBar("acp-agent-select", "Agent", "data-acp-agent", "Loading agents…")}
      <div class="stack" data-join-panel hidden>
        <p class="voice-note" data-join-guidance></p>
        <button type="button" class="action-btn" data-show-live>Go to live sessions</button>
      </div>
      ${selectBar("acp-project-select", "Project", "data-acp-project", "Loading projects…", "data-acp-project-bar hidden")}
      ${selectBar("acp-resume-select", "Resume", "data-acp-resume", "New session", "data-acp-resume-bar hidden")}
      <div class="micro-status" data-acp-status hidden></div>
      <div class="inline-error" data-acp-error hidden></div>
      <button type="submit" class="action-btn action-btn-call" data-acp-submit disabled hidden>Start session</button>
    </form>
  `;

  const q = (sel) => container.querySelector(sel);
  const form = q("[data-acp-start-form]");
  const refreshBtn = q("[data-acp-refresh]");
  const agentSelect = q("[data-acp-agent]");
  const joinPanel = q("[data-join-panel]");
  const joinGuidance = q("[data-join-guidance]");
  const showLiveBtn = q("[data-show-live]");
  const projectBar = q("[data-acp-project-bar]");
  const resumeBar = q("[data-acp-resume-bar]");
  const projectSelect = q("[data-acp-project]");
  const resumeSelect = q("[data-acp-resume]");
  const statusEl = q("[data-acp-status]");
  const errorEl = q("[data-acp-error]");
  const submitBtn = q("[data-acp-submit]");

  const selectedAdapter = () => adapters.find((a) => a.id === agentSelect.value) || null;
  const canStart = (adapter) =>
    Boolean(adapter && (adapter.mode === "start" || (adapter.mode === "host" && adapter.installed !== false)));
  const syncSubmit = () => {
    const adapter = selectedAdapter();
    submitBtn.disabled = !canStart(adapter) || !projectSelect.value;
  };

  async function loadHistory(seq) {
    const adapter = selectedAdapter();
    const cwd = projectSelect.value;
    resumeSelect.innerHTML = `<option value="">New session</option>`;
    resumeSelect.disabled = true;
    if (!canStart(adapter) || !cwd) return setBanner(statusEl, "");

    setBanner(statusEl, "Checking session history…");
    try {
      const data = await requestJson(`/api/agents/history?${new URLSearchParams({ agent: adapter.id, cwd })}`);
      if (destroyed || seq !== choiceSeq || !canStart(selectedAdapter())) return;
      const sessions = Array.isArray(data?.sessions) ? data.sessions : [];
      resumeSelect.innerHTML = `<option value="">New session</option>`;
      let resumableCount = 0;
      let liveCount = 0;
      for (const item of sessions) {
        const opt = document.createElement("option");
        const when = formatUpdated(item.updated_at);
        const isLive = Boolean(item.live) || item.resumable === false;
        const label = item.title || item.session_id;
        opt.value = item.session_id;
        if (isLive) {
          liveCount += 1;
          opt.disabled = true;
          opt.textContent = when ? `${label} (live — watch above, ${when})` : `${label} (live — watch above)`;
        } else {
          resumableCount += 1;
          opt.textContent = when ? `${label} (${when})` : label;
        }
        resumeSelect.appendChild(opt);
      }
      resumeSelect.disabled = resumableCount === 0;
      const summaryParts = [];
      if (liveCount > 0) summaryParts.push(`${liveCount} live session${liveCount === 1 ? "" : "s"}`);
      if (resumableCount > 0) summaryParts.push(`${resumableCount} resumable`);
      setBanner(
        statusEl,
        summaryParts.length > 0
          ? `${summaryParts.join(", ")} in this project.`
          : data?.supported
            ? "No prior sessions in this project."
            : "This adapter starts fresh sessions only.",
        adapter.mode === "start" ? adapter.guidance : ""
      );
    } catch (err) {
      if (destroyed || seq !== choiceSeq || !canStart(selectedAdapter())) return;
      setBanner(statusEl, "");
      setBanner(errorEl, `Could not load session history: ${err.message}`);
    }
  }

  async function ensureProjects(seq) {
    if (projectsLoaded) return true;
    projectSelect.disabled = resumeSelect.disabled = submitBtn.disabled = true;
    setBanner(statusEl, "Loading projects…");
    try {
      const projectsData = await requestJson("/api/agents/projects");
      if (destroyed || seq !== choiceSeq || !canStart(selectedAdapter())) return false;
      fillSelect(projectSelect, projectsData?.projects || [], "No git repositories found", (p) => ({
        value: p.path,
        text: `${p.name} (${p.path})`,
      }));
      projectsLoaded = true;
      setBanner(statusEl, "");
      return true;
    } catch (err) {
      if (destroyed || seq !== choiceSeq || !canStart(selectedAdapter())) return false;
      setBanner(statusEl, "");
      setBanner(errorEl, err.message || "Failed to load projects.");
      return false;
    }
  }

  async function syncAgentMode(seq) {
    const adapter = selectedAdapter();
    resetRequestId();
    setBanner(errorEl, "");
    if (!adapter) {
      joinPanel.hidden = projectBar.hidden = resumeBar.hidden = submitBtn.hidden = true;
      setBanner(statusEl, "");
      syncSubmit();
      return;
    }
    if (!canStart(adapter)) {
      const missingNote = adapter.installed === false ? ` (${adapter.command} not found on PATH.)` : "";
      joinGuidance.textContent = `${adapter.guidance || "Run /attach pair in a terminal, then watch or call it from Live sessions."}${missingNote}`;
      joinPanel.hidden = false;
      projectBar.hidden = resumeBar.hidden = submitBtn.hidden = true;
      setBanner(statusEl, "");
      syncSubmit();
      return;
    }
    if (adapter.mode === "host") {
      joinGuidance.textContent = adapter.guidance || "Start a new session below, or watch an existing live session above.";
      joinPanel.hidden = false;
    } else {
      joinPanel.hidden = true;
    }
    projectBar.hidden = resumeBar.hidden = submitBtn.hidden = false;
    const ok = await ensureProjects(seq);
    if (!ok || destroyed || seq !== choiceSeq || !canStart(selectedAdapter())) return;
    syncSubmit();
    if (projectSelect.value) await loadHistory(seq);
  }

  async function loadChoices() {
    const seq = ++choiceSeq;
    const previous = agentSelect.value;
    projectsLoaded = false;
    setBanner(errorEl, "");
    setBanner(statusEl, "Loading agents…");
    agentSelect.disabled = projectSelect.disabled = resumeSelect.disabled = submitBtn.disabled = true;
    joinPanel.hidden = projectBar.hidden = resumeBar.hidden = submitBtn.hidden = true;
    try {
      const agentsData = await requestJson("/api/agents");
      if (destroyed || seq !== choiceSeq) return;
      onCatalog?.(agentsData);
      adapters = Array.isArray(agentsData?.adapters) ? agentsData.adapters : [];
      fillSelect(agentSelect, adapters, "No agents available", (a) => ({
        value: a.id,
        text: a.name || a.id,
      }));
      if (previous && adapters.some((a) => a.id === previous)) agentSelect.value = previous;
      setBanner(statusEl, "");
      await syncAgentMode(seq);
    } catch (err) {
      if (destroyed || seq !== choiceSeq) return;
      setBanner(statusEl, "");
      setBanner(errorEl, err.message || "Failed to load agents.");
    }
  }

  agentSelect.addEventListener("change", () => syncAgentMode(++choiceSeq));
  projectSelect.addEventListener("change", () => {
    const seq = ++choiceSeq;
    resetRequestId();
    setBanner(errorEl, "");
    syncSubmit();
    loadHistory(seq);
  });
  resumeSelect.addEventListener("change", resetRequestId);
  refreshBtn.addEventListener("click", loadChoices);
  showLiveBtn.addEventListener("click", () => onShowLive?.());

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    const adapter = selectedAdapter();
    if (!canStart(adapter) || !projectSelect.value) return;
    setBanner(errorEl, "");
    submitBtn.disabled = true;
    submitBtn.textContent = "Starting…";
    if (!pendingRequestId) pendingRequestId = makeRequestId();
    try {
      const body = {
        agent: adapter.id,
        cwd: projectSelect.value,
        ...(resumeSelect.value && { resume: resumeSelect.value }),
        ...(adapter.mode === "host" && { request_id: pendingRequestId }),
      };
      const target = await requestJson("/api/agents/sessions", { method: "POST", body });
      resetRequestId();
      if (!destroyed) notifyStart?.(target);
    } catch (err) {
      if (!destroyed) setBanner(errorEl, err.message || "Failed to start session.");
    } finally {
      if (!destroyed) {
        submitBtn.textContent = "Start session";
        syncSubmit();
      }
    }
  });

  loadChoices();
  return () => {
    destroyed = true;
    container.innerHTML = "";
  };
}
