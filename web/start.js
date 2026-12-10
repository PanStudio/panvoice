const CHEVRON_SVG = `<svg class="select-chevron" viewBox="0 0 20 20" width="16" height="16" fill="none" aria-hidden="true"><path d="M5 7.5 10 12.5 15 7.5" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" /></svg>`;

async function fetchJson(url, options = {}) {
  const headers = { ...(options.headers || {}) };
  let body = options.body;
  if (body !== undefined && typeof body !== "string") {
    headers["Content-Type"] = "application/json";
    body = JSON.stringify(body);
  }
  const res = await fetch(url, { ...options, headers, body });
  const ct = res.headers.get("content-type") || "";
  const data = ct.includes("application/json") ? await res.json() : await res.text();
  if (!res.ok) {
    const detail =
      typeof data === "string"
        ? data
        : typeof data?.detail === "string"
          ? data.detail
          : res.statusText || `HTTP ${res.status}`;
    throw new Error(detail);
  }
  return data;
}

function formatUpdated(isoOrUnix) {
  if (!isoOrUnix) return "";
  const ms = typeof isoOrUnix === "number" ? isoOrUnix * 1000 : Date.parse(isoOrUnix);
  if (!Number.isFinite(ms)) return "";
  const mins = Math.max(0, Math.round((Date.now() - ms) / 60000));
  if (mins < 1) return "just now";
  if (mins < 60) return `${mins}m ago`;
  const hrs = Math.round(mins / 60);
  if (hrs < 48) return `${hrs}h ago`;
  return `${Math.round(hrs / 24)}d ago`;
}

/**
 * Render the Start ACP Session flow into `container`.
 *
 * Calls GET /api/agents, GET /api/agents/projects, GET /api/agents/history,
 * and POST /api/agents/sessions. Invokes `onStart(target)` with the returned
 * Target JSON `{ session_id, host, agent }` when a session starts.
 */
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

      <div class="call-target-bar">
        <label class="micro-label" for="acp-agent-select">Agent</label>
        <div class="select-wrap">
          <select id="acp-agent-select" class="target-select" data-acp-agent disabled>
            <option value="">Loading adapters…</option>
          </select>
          ${CHEVRON_SVG}
        </div>
      </div>

      <div class="call-target-bar">
        <label class="micro-label" for="acp-project-select">Project</label>
        <div class="select-wrap">
          <select id="acp-project-select" class="target-select" data-acp-project disabled>
            <option value="">Loading projects…</option>
          </select>
          ${CHEVRON_SVG}
        </div>
      </div>

      <div class="call-target-bar">
        <label class="micro-label" for="acp-resume-select">Resume</label>
        <div class="select-wrap">
          <select id="acp-resume-select" class="target-select" data-acp-resume disabled>
            <option value="">New session</option>
          </select>
          ${CHEVRON_SVG}
        </div>
      </div>

      <div class="micro-status" data-acp-status hidden></div>
      <div class="inline-error" data-acp-error hidden></div>

      <button type="submit" class="action-btn action-btn-call" data-acp-submit disabled>
        Start session
      </button>
    </form>
  `;

  const form = container.querySelector("[data-acp-start-form]");
  const refreshBtn = container.querySelector("[data-acp-refresh]");
  const agentSelect = container.querySelector("[data-acp-agent]");
  const projectSelect = container.querySelector("[data-acp-project]");
  const resumeSelect = container.querySelector("[data-acp-resume]");
  const statusEl = container.querySelector("[data-acp-status]");
  const errorEl = container.querySelector("[data-acp-error]");
  const submitBtn = container.querySelector("[data-acp-submit]");

  function setError(message) {
    if (!message) {
      errorEl.textContent = "";
      errorEl.hidden = true;
      return;
    }
    errorEl.textContent = message;
    errorEl.hidden = false;
  }

  function setStatus(message) {
    if (!message) {
      statusEl.textContent = "";
      statusEl.hidden = true;
      return;
    }
    statusEl.textContent = message;
    statusEl.hidden = false;
  }

  function syncSubmitState() {
    submitBtn.disabled = !agentSelect.value || !projectSelect.value;
  }

  async function loadHistory() {
    const seq = ++historySeq;
    const agent = agentSelect.value;
    const cwd = projectSelect.value;

    resumeSelect.innerHTML = `<option value="">New session</option>`;
    resumeSelect.disabled = true;

    if (!agent || !cwd) {
      setStatus("");
      return;
    }

    setStatus("Checking resumable history…");
    try {
      const qs = new URLSearchParams({ agent, cwd });
      const data = await fetchJson(`/api/agents/history?${qs.toString()}`);
      if (destroyed || seq !== historySeq) return;

      const sessions = Array.isArray(data?.sessions) ? data.sessions : [];
      resumeSelect.innerHTML = `<option value="">New session</option>`;
      for (const item of sessions) {
        const opt = document.createElement("option");
        opt.value = item.session_id;
        const when = formatUpdated(item.updated_at);
        opt.textContent = when ? `${item.title || item.session_id} (${when})` : item.title || item.session_id;
        resumeSelect.appendChild(opt);
      }
      resumeSelect.disabled = sessions.length === 0;
      setStatus(
        sessions.length > 0
          ? `${sessions.length} resumable session${sessions.length === 1 ? "" : "s"} found.`
          : data?.supported
            ? "No prior sessions in this project."
            : "This adapter starts fresh sessions only."
      );
    } catch (err) {
      if (destroyed || seq !== historySeq) return;
      setStatus("");
      setError(`Could not load session history: ${err.message}`);
    }
  }

  async function loadChoices() {
    setError("");
    setStatus("Loading adapters and projects…");
    agentSelect.disabled = true;
    projectSelect.disabled = true;
    resumeSelect.disabled = true;
    submitBtn.disabled = true;

    try {
      const [adaptersData, projectsData] = await Promise.all([
        fetchJson("/api/agents"),
        fetchJson("/api/agents/projects"),
      ]);
      if (destroyed) return;

      const adapters = Array.isArray(adaptersData?.adapters) ? adaptersData.adapters : [];
      const projects = Array.isArray(projectsData?.projects) ? projectsData.projects : [];

      agentSelect.innerHTML = "";
      if (adapters.length === 0) {
        agentSelect.innerHTML = `<option value="">No adapters installed</option>`;
      } else {
        for (const adapter of adapters) {
          const opt = document.createElement("option");
          opt.value = adapter.id;
          opt.textContent = adapter.name || adapter.id;
          agentSelect.appendChild(opt);
        }
        agentSelect.disabled = false;
      }

      projectSelect.innerHTML = "";
      if (projects.length === 0) {
        projectSelect.innerHTML = `<option value="">No git repositories found</option>`;
      } else {
        for (const project of projects) {
          const opt = document.createElement("option");
          opt.value = project.path;
          opt.textContent = `${project.name} (${project.path})`;
          projectSelect.appendChild(opt);
        }
        projectSelect.disabled = false;
      }

      setStatus("");
      syncSubmitState();
      if (agentSelect.value && projectSelect.value) {
        await loadHistory();
      }
    } catch (err) {
      if (destroyed) return;
      setStatus("");
      setError(err.message || "Failed to load agents or projects.");
    }
  }

  agentSelect.addEventListener("change", () => {
    setError("");
    syncSubmitState();
    loadHistory();
  });

  projectSelect.addEventListener("change", () => {
    setError("");
    syncSubmitState();
    loadHistory();
  });

  refreshBtn.addEventListener("click", () => {
    loadChoices();
  });

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    if (!agentSelect.value || !projectSelect.value) return;

    setError("");
    submitBtn.disabled = true;
    submitBtn.textContent = "Starting…";
    try {
      const payload = {
        agent: agentSelect.value,
        cwd: projectSelect.value,
      };
      if (resumeSelect.value) {
        payload.resume = resumeSelect.value;
      }
      const target = await fetchJson("/api/agents/sessions", {
        method: "POST",
        body: payload,
      });
      if (destroyed) return;
      notifyStart?.(target);
    } catch (err) {
      if (destroyed) return;
      setError(err.message || "Failed to start session.");
    } finally {
      if (!destroyed) {
        submitBtn.textContent = "Start session";
        syncSubmitState();
      }
    }
  });

  loadChoices();

  return () => {
    destroyed = true;
    container.innerHTML = "";
  };
}
