import { requestJson } from "./api.js";

const CHEVRON_SVG = `<svg class="select-chevron" viewBox="0 0 20 20" width="16" height="16" fill="none" aria-hidden="true"><path d="M5 7.5 10 12.5 15 7.5" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" /></svg>`;

function selectBar(id, label, attr, placeholder) {
  return `
    <div class="call-target-bar">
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

function setBanner(el, message) {
  el.textContent = message || "";
  el.hidden = !message;
}

export function renderStartSession(container, onStart) {
  const notifyStart = typeof onStart === "function" ? onStart : onStart?.onStart;
  let destroyed = false;
  let historySeq = 0;

  container.innerHTML = `
    <form class="card" data-acp-start-form>
      <div class="section-head">
        <h2 class="section-title">Start agent session</h2>
        <button type="button" class="ghost-btn" data-acp-refresh>Refresh</button>
      </div>
      ${selectBar("acp-agent-select", "Agent", "data-acp-agent", "Loading adapters…")}
      ${selectBar("acp-project-select", "Project", "data-acp-project", "Loading projects…")}
      ${selectBar("acp-resume-select", "Resume", "data-acp-resume", "New session")}
      <div class="micro-status" data-acp-status hidden></div>
      <div class="inline-error" data-acp-error hidden></div>
      <button type="submit" class="action-btn action-btn-call" data-acp-submit disabled>Start session</button>
    </form>
  `;

  const q = (sel) => container.querySelector(sel);
  const form = q("[data-acp-start-form]");
  const refreshBtn = q("[data-acp-refresh]");
  const agentSelect = q("[data-acp-agent]");
  const projectSelect = q("[data-acp-project]");
  const resumeSelect = q("[data-acp-resume]");
  const statusEl = q("[data-acp-status]");
  const errorEl = q("[data-acp-error]");
  const submitBtn = q("[data-acp-submit]");
  const syncSubmit = () => {
    submitBtn.disabled = !agentSelect.value || !projectSelect.value;
  };

  async function loadHistory() {
    const seq = ++historySeq;
    const agent = agentSelect.value;
    const cwd = projectSelect.value;
    resumeSelect.innerHTML = `<option value="">New session</option>`;
    resumeSelect.disabled = true;
    if (!agent || !cwd) return setBanner(statusEl, "");

    setBanner(statusEl, "Checking resumable history…");
    try {
      const data = await requestJson(`/api/agents/history?${new URLSearchParams({ agent, cwd })}`);
      if (destroyed || seq !== historySeq) return;
      const sessions = Array.isArray(data?.sessions) ? data.sessions : [];
      resumeSelect.innerHTML = `<option value="">New session</option>`;
      for (const item of sessions) {
        const opt = document.createElement("option");
        const when = formatUpdated(item.updated_at);
        opt.value = item.session_id;
        opt.textContent = when ? `${item.title || item.session_id} (${when})` : item.title || item.session_id;
        resumeSelect.appendChild(opt);
      }
      resumeSelect.disabled = sessions.length === 0;
      setBanner(
        statusEl,
        sessions.length > 0
          ? `${sessions.length} resumable session${sessions.length === 1 ? "" : "s"} found.`
          : data?.supported
            ? "No prior sessions in this project."
            : "This adapter starts fresh sessions only."
      );
    } catch (err) {
      if (destroyed || seq !== historySeq) return;
      setBanner(statusEl, "");
      setBanner(errorEl, `Could not load session history: ${err.message}`);
    }
  }

  async function loadChoices() {
    setBanner(errorEl, "");
    setBanner(statusEl, "Loading adapters and projects…");
    agentSelect.disabled = projectSelect.disabled = resumeSelect.disabled = submitBtn.disabled = true;
    try {
      const [adaptersData, projectsData] = await Promise.all([
        requestJson("/api/agents"),
        requestJson("/api/agents/projects"),
      ]);
      if (destroyed) return;
      fillSelect(agentSelect, adaptersData?.adapters || [], "No adapters installed", (a) => ({
        value: a.id,
        text: a.name || a.id,
      }));
      fillSelect(projectSelect, projectsData?.projects || [], "No git repositories found", (p) => ({
        value: p.path,
        text: `${p.name} (${p.path})`,
      }));
      setBanner(statusEl, "");
      syncSubmit();
      if (agentSelect.value && projectSelect.value) await loadHistory();
    } catch (err) {
      if (destroyed) return;
      setBanner(statusEl, "");
      setBanner(errorEl, err.message || "Failed to load agents or projects.");
    }
  }

  const onChoiceChange = () => {
    setBanner(errorEl, "");
    syncSubmit();
    loadHistory();
  };
  agentSelect.addEventListener("change", onChoiceChange);
  projectSelect.addEventListener("change", onChoiceChange);
  refreshBtn.addEventListener("click", loadChoices);

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    if (!agentSelect.value || !projectSelect.value) return;
    setBanner(errorEl, "");
    submitBtn.disabled = true;
    submitBtn.textContent = "Starting…";
    try {
      const body = { agent: agentSelect.value, cwd: projectSelect.value, ...(resumeSelect.value && { resume: resumeSelect.value }) };
      const target = await requestJson("/api/agents/sessions", { method: "POST", body });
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
