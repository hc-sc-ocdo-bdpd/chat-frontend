const state = {
  catalog: null,
  projects: [],
  conversations: [],
  activeConversationId: null,
  activeConversation: null,
  activeProjectFilter: "all",
  editingProjectId: null,
  pendingAttachments: [],
  pendingAttachmentsByConversation: new Map(),
  attachmentUploads: new Set(),
  generations: new Map(),
  generationConnections: new Map(),
  pendingGenerationConversations: new Set(),
};

const el = {
  sidebar: document.getElementById("sidebar"),
  sidebarToggle: document.getElementById("sidebar-toggle"),
  conversationList: document.getElementById("conversation-list"),
  conversationCount: document.getElementById("conversation-count"),
  newChat: document.getElementById("new-chat"),
  projectList: document.getElementById("project-list"),
  addProject: document.getElementById("add-project"),
  allChatsFilter: document.getElementById("all-chats-filter"),
  generalChatsFilter: document.getElementById("general-chats-filter"),
  activeProjectBadge: document.getElementById("active-project-badge"),
  messages: document.getElementById("messages"),
  model: document.getElementById("model-select"),
  reasoning: document.getElementById("reasoning-select"),
  verbosity: document.getElementById("verbosity-select"),
  codeInterpreter: document.getElementById("code-interpreter"),
  webSearch: document.getElementById("web-search"),
  webSearchOptions: document.getElementById("web-search-options"),
  webAllowedDomains: document.getElementById("web-allowed-domains"),
  webBlockedDomains: document.getElementById("web-blocked-domains"),
  maxOutputTokens: document.getElementById("max-output-tokens"),
  codeMemoryLimit: document.getElementById("code-memory-limit"),
  freshCodeInterpreter: document.getElementById("fresh-code-interpreter"),
  settingsToggle: document.getElementById("settings-toggle"),
  settingsPanel: document.getElementById("settings-panel"),
  projectContext: document.getElementById("project-context"),
  pendingFiles: document.getElementById("pending-files"),
  attachmentStatus: document.getElementById("attachment-status"),
  fileDropOverlay: document.getElementById("file-drop-overlay"),
  fileInput: document.getElementById("file-input"),
  messageInput: document.getElementById("message-input"),
  sendButton: document.getElementById("send-button"),
  composerNote: document.getElementById("composer-note"),
  toast: document.getElementById("toast"),

  projectModal: document.getElementById("project-modal"),
  projectModalTitle: document.getElementById("project-modal-title"),
  projectModalClose: document.getElementById("project-modal-close"),
  projectName: document.getElementById("project-name"),
  projectInstructions: document.getElementById("project-instructions"),
  projectModel: document.getElementById("project-model"),
  projectFileInput: document.getElementById("project-file-input"),
  projectFilesList: document.getElementById("project-files-list"),
  saveProject: document.getElementById("save-project"),
  cancelProject: document.getElementById("cancel-project"),
  deleteProject: document.getElementById("delete-project"),
};

async function api(path, options = {}) {
  const response = await fetch(path, {
    headers: {
      ...(options.body instanceof FormData
        ? {}
        : { "Content-Type": "application/json" }),
      ...(options.headers || {}),
    },
    ...options,
  });

  if (!response.ok) {
    let message = `${response.status} ${response.statusText}`;
    try {
      const data = await response.json();
      message = data.detail || message;
    } catch (_) {}
    throw new Error(message);
  }

  if (response.status === 204) return null;
  return response.json();
}

async function streamEvents(path, onEvent, signal) {
  const response = await fetch(path, {
    headers: { Accept: "text/event-stream" },
    signal,
  });

  if (!response.ok) {
    let message = `${response.status} ${response.statusText}`;
    try {
      const data = await response.json();
      message = data.detail || message;
    } catch (_) {}
    throw new Error(message);
  }

  if (!response.body) {
    throw new Error("This browser did not provide a streaming response body");
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";

  while (true) {
    const { value, done } = await reader.read();
    buffer += decoder.decode(value || new Uint8Array(), { stream: !done });

    const blocks = buffer.split(/\r?\n\r?\n/);
    buffer = blocks.pop() || "";

    for (const block of blocks) {
      const data = block
        .split(/\r?\n/)
        .filter((line) => line.startsWith("data:"))
        .map((line) => line.slice(5).trimStart())
        .join("\n");

      if (!data) continue;
      await onEvent(JSON.parse(data));
    }

    if (done) break;
  }

  if (buffer.trim()) {
    const data = buffer
      .split(/\r?\n/)
      .filter((line) => line.startsWith("data:"))
      .map((line) => line.slice(5).trimStart())
      .join("\n");
    if (data) await onEvent(JSON.parse(data));
  }
}

function showToast(message) {
  el.toast.textContent = message;
  el.toast.classList.remove("hidden");
  clearTimeout(showToast.timer);
  showToast.timer = setTimeout(() => el.toast.classList.add("hidden"), 4500);
}

function currentModel() {
  return state.catalog.models.find((item) => item.id === el.model.value);
}

function projectById(projectId) {
  return state.projects.find((project) => project.id === projectId) || null;
}

const ACTIVE_GENERATION_STATUSES = new Set(["queued", "running", "cancelling"]);

function mergeGeneratedFiles(existing = [], incoming = []) {
  const merged = [];
  const index = new Map();
  [...existing, ...incoming].forEach((file) => {
    if (!file || typeof file !== "object") return;
    const key = file.id || file.url || file.sandbox_path || file.filename;
    if (!key) return;
    if (index.has(key)) {
      Object.assign(merged[index.get(key)], file);
    } else {
      index.set(key, merged.length);
      merged.push({ ...file });
    }
  });
  return merged;
}

function registerGeneration(snapshot) {
  const existing = state.generations.get(snapshot.id);
  if (existing && Number(snapshot.last_sequence || 0) < Number(existing.lastSequence || 0)) return existing;
  if (existing && !ACTIVE_GENERATION_STATUSES.has(existing.status) && ACTIVE_GENERATION_STATUSES.has(snapshot.status)) return existing;
  const generation = existing || { id: snapshot.id };
  const snapshotAnswer = snapshot.assistant_text;
  const existingAnswer = generation.assistantText || "";
  const snapshotReasoning = snapshot.reasoning_summary;
  const existingReasoning = generation.reasoningText || "";
  const previousActivities = Array.from(generation.activities || []);
  const previousGeneratedFiles = Array.from(generation.generatedFiles || []);
  const previousSequence = Number(generation.lastSequence || 0);
  const previousView = generation.view || null;
  const wasFinalized = generation.finalized || false;

  Object.assign(generation, snapshot);
  generation.conversationId =
    snapshot.conversation_id || generation.conversationId;
  generation.assistantText =
    snapshotAnswer === undefined ||
    String(snapshotAnswer).length < existingAnswer.length
      ? existingAnswer
      : String(snapshotAnswer);
  generation.reasoningText =
    snapshotReasoning === undefined ||
    String(snapshotReasoning).length < existingReasoning.length
      ? existingReasoning
      : String(snapshotReasoning);
  generation.activities = new Set([
    ...previousActivities,
    ...(snapshot.activities || []),
  ]);
  generation.generatedFiles = mergeGeneratedFiles(
    previousGeneratedFiles,
    snapshot.generated_files || []
  );
  generation.lastSequence = Math.max(
    Number(snapshot.last_sequence || 0),
    previousSequence
  );
  generation.view = previousView;
  generation.finalized = wasFinalized;
  state.generations.set(generation.id, generation);
  return generation;
}

function generationForConversation(conversationId) {
  for (const generation of state.generations.values()) {
    if (
      generation.conversationId === conversationId &&
      ACTIVE_GENERATION_STATUSES.has(generation.status)
    ) {
      return generation;
    }
  }

  const conversation = state.conversations.find(
    (item) => item.id === conversationId
  );
  if (
    conversation?.generation_id &&
    ACTIVE_GENERATION_STATUSES.has(conversation.generation_status)
  ) {
    return {
      id: conversation.generation_id,
      conversationId,
      status: conversation.generation_status,
      status_label: conversation.generation_status_label || "Thinking",
    };
  }
  return null;
}

function isConversationBusy(conversationId) {
  return (
    state.pendingGenerationConversations.has(conversationId) ||
    Boolean(generationForConversation(conversationId))
  );
}

function isActiveConversationBusy() {
  return Boolean(
    state.activeConversationId &&
      isConversationBusy(state.activeConversationId)
  );
}

function fillSelect(select, values, selectedValue, mapLabel = (value) => value) {
  select.innerHTML = "";
  values.forEach((value) => {
    const option = document.createElement("option");
    option.value = typeof value === "string" ? value : value.id;
    option.textContent = mapLabel(value);
    if (option.value === selectedValue) option.selected = true;
    select.appendChild(option);
  });
}

function refreshModelSelect(selectedModel) {
  const fallback = state.catalog.models.some(
    (model) => model.id === selectedModel
  )
    ? selectedModel
    : state.catalog.default_model;
  fillSelect(
    el.model,
    state.catalog.models,
    fallback,
    (model) => model.label
  );
  refreshModelControls();
}

function refreshModelControls() {
  const model = currentModel();
  if (!model) return;

  const previousReasoning = el.reasoning.value;
  const previousVerbosity = el.verbosity.value;

  fillSelect(
    el.reasoning,
    model.reasoning_efforts,
    model.reasoning_efforts.includes(previousReasoning)
      ? previousReasoning
      : model.default_reasoning_effort,
    (value) =>
      value === "auto"
        ? "Auto"
        : value[0].toUpperCase() + value.slice(1)
  );
  fillSelect(
    el.verbosity,
    model.verbosity_options,
    model.verbosity_options.includes(previousVerbosity)
      ? previousVerbosity
      : model.default_verbosity,
    (value) => value[0].toUpperCase() + value.slice(1)
  );

  el.codeInterpreter.checked = model.default_code_interpreter;
  el.codeInterpreter.disabled = !model.supports_code_interpreter;
  el.webSearch.checked = Boolean(model.default_web_search);
  el.webSearch.disabled = !model.supports_web_search;
  el.maxOutputTokens.value = model.default_max_output_tokens;
  updateToolControls();
}

function updateToolControls() {
  const codeEnabled = el.codeInterpreter.checked && !el.codeInterpreter.disabled;
  el.codeMemoryLimit.disabled = !codeEnabled;
  el.freshCodeInterpreter.disabled = !codeEnabled;
  const webEnabled = el.webSearch.checked && !el.webSearch.disabled;
  el.webSearchOptions.classList.toggle("disabled", !webEnabled);
  el.webAllowedDomains.disabled = !webEnabled;
  el.webBlockedDomains.disabled = !webEnabled;

  const activeTools = [];
  if (el.codeInterpreter.checked && !el.codeInterpreter.disabled) {
    activeTools.push("Code");
  }
  if (webEnabled) {
    activeTools.push("Thorough web research");
  }

  el.composerNote.textContent = activeTools.length
    ? `${activeTools.join(" · ")} enabled for this message.`
    : "No tools enabled for this message.";
}

function updateWebSearchControls() {
  updateToolControls();
}

function parseDomainList(value) {
  const seen = new Set();
  return value
    .split(/[\s,]+/)
    .map((item) => item.trim().toLowerCase())
    .map((item) => item.replace(/^https?:\/\//, "").split("/")[0])
    .filter((item) => item && !seen.has(item) && seen.add(item))
    .slice(0, 100);
}

function applyProjectDefaults(project) {
  if (!project) return;
  refreshModelSelect(project.default_model_id);
}

function filteredConversations() {
  if (state.activeProjectFilter === "all") return state.conversations;
  if (state.activeProjectFilter === "general") {
    return state.conversations.filter((conversation) => !conversation.project_id);
  }
  return state.conversations.filter(
    (conversation) => conversation.project_id === state.activeProjectFilter
  );
}

function renderProjects() {
  el.allChatsFilter.classList.toggle(
    "active", state.activeProjectFilter === "all"
  );
  el.generalChatsFilter.classList.toggle(
    "active", state.activeProjectFilter === "general"
  );

  el.projectList.innerHTML = "";

  state.projects.forEach((project) => {
    const row = document.createElement("div");
    row.className = "project-row";
    if (state.activeProjectFilter === project.id) row.classList.add("active");

    const select = document.createElement("button");
    select.className = "project-select";
    select.type = "button";

    const name = document.createElement("span");
    name.className = "project-name";
    name.textContent = project.name;

    const count = document.createElement("span");
    count.className = "project-count";
    count.textContent = String(project.conversation_count || 0);

    select.append(name, count);
    select.addEventListener("click", () => selectProjectFilter(project.id));

    const settings = document.createElement("button");
    settings.className = "mini-button project-settings";
    settings.type = "button";
    settings.title = "Project settings";
    settings.textContent = "•••";
    settings.addEventListener("click", (event) => {
      event.stopPropagation();
      openProjectModal(project.id);
    });

    row.append(select, settings);
    el.projectList.appendChild(row);
  });
}

function renderConversations() {
  const conversations = filteredConversations();
  el.conversationList.innerHTML = "";
  el.conversationCount.textContent = String(conversations.length);

  conversations.forEach((conversation) => {
    const row = document.createElement("div");
    row.className = "conversation-item";
    if (conversation.id === state.activeConversationId) {
      row.classList.add("active");
    }

    const generation = generationForConversation(conversation.id);
    const generationPending = state.pendingGenerationConversations.has(
      conversation.id
    );
    let statusDot = null;
    if (generation || generationPending) {
      statusDot = document.createElement("span");
      statusDot.className = "conversation-status-dot generation-running";
      statusDot.title = generation?.status_label || "Starting response";
      statusDot.setAttribute("aria-label", "Response in progress");
    } else if (
      conversation.unread &&
      conversation.id !== state.activeConversationId
    ) {
      statusDot = document.createElement("span");
      statusDot.className = "conversation-status-dot generation-unread";
      statusDot.title = "New response";
      statusDot.setAttribute("aria-label", "New response");
    }

    const titleWrap = document.createElement("div");
    titleWrap.className = "conversation-title-wrap";

    const title = document.createElement("div");
    title.className = "conversation-title";
    title.textContent = conversation.title;
    titleWrap.appendChild(title);

    if (state.activeProjectFilter === "all" && conversation.project_name) {
      const projectLabel = document.createElement("div");
      projectLabel.className = "conversation-project-label";
      projectLabel.textContent = conversation.project_name;
      titleWrap.appendChild(projectLabel);
    }

    const actions = document.createElement("div");
    actions.className = "conversation-actions";

    const move = document.createElement("button");
    move.className = "mini-button";
    move.title = "Move chat";
    move.textContent = "↪";
    move.addEventListener("click", async (event) => {
      event.stopPropagation();
      await moveConversation(conversation);
    });

    const rename = document.createElement("button");
    rename.className = "mini-button";
    rename.title = "Rename";
    rename.textContent = "✎";
    rename.addEventListener("click", async (event) => {
      event.stopPropagation();
      const next = prompt("Conversation title", conversation.title);
      if (!next?.trim()) return;
      await api(`/api/conversations/${conversation.id}`, {
        method: "PATCH",
        body: JSON.stringify({ title: next.trim() }),
      });
      await loadConversations();
    });

    const remove = document.createElement("button");
    remove.className = "mini-button";
    remove.title = "Delete";
    remove.textContent = "×";
    remove.disabled = Boolean(generation || generationPending);
    if (generation || generationPending) {
      remove.title = "Stop the response before deleting this chat";
    }
    remove.addEventListener("click", async (event) => {
      event.stopPropagation();
      if (!confirm(`Delete "${conversation.title}"?`)) return;
      await api(`/api/conversations/${conversation.id}`, { method: "DELETE" });
      state.pendingAttachmentsByConversation.delete(conversation.id);
      if (state.activeConversationId === conversation.id) {
        state.activeConversationId = null;
        state.activeConversation = null;
        setPendingAttachments([]);
      }
      await loadConversations();
      const next = filteredConversations()[0];
      if (next) {
        await openConversation(next.id);
      } else {
        renderEmpty();
      }
    });

    actions.append(move, rename, remove);
    if (statusDot) row.appendChild(statusDot);
    row.append(titleWrap, actions);
    row.addEventListener("click", () => openConversation(conversation.id));
    el.conversationList.appendChild(row);
  });
}

function renderEmpty() {
  const project =
    state.activeProjectFilter !== "all" &&
    state.activeProjectFilter !== "general"
      ? projectById(state.activeProjectFilter)
      : null;

  el.messages.innerHTML = `
    <div class="welcome">
      <h1>${escapeHtml(project?.name || state.catalog?.title || "Chat")}</h1>
      <p>${
        project
          ? "Start a chat using this project's instructions and persistent files."
          : "Select a model, attach files, and start a conversation."
      }</p>
    </div>
  `;
  renderProjectContext();
}

function escapeHtml(value) {
  const node = document.createElement("div");
  node.textContent = value ?? "";
  return node.innerHTML;
}


let mathTypesetTimer = null;
const pendingMathContainers = new Set();

function clearMathTypeset(container) {
  if (!container || !window.MathJax?.typesetClear) return;
  try {
    window.MathJax.typesetClear([container]);
  } catch (error) {
    console.debug("MathJax clear skipped", error);
  }
}

function scheduleMathTypeset(container) {
  if (!container) return;
  pendingMathContainers.add(container);
  clearTimeout(mathTypesetTimer);
  mathTypesetTimer = setTimeout(async () => {
    const containers = Array.from(pendingMathContainers).filter((item) =>
      document.body.contains(item)
    );
    pendingMathContainers.clear();
    if (!containers.length) return;

    try {
      if (!window.MathJax?.startup?.promise) return;
      await window.MathJax.startup.promise;
      await window.MathJax.typesetPromise(containers);
    } catch (error) {
      console.warn("Math rendering failed", error);
    }
  }, 80);
}

function appendPlainText(container, text) {
  if (!text) return;
  container.appendChild(document.createTextNode(text));
}

function normalizedBasename(value) {
  let decoded = value;
  try {
    decoded = decodeURIComponent(value);
  } catch (_) {}

  const normalized = decoded.replace(/\\/g, "/");
  return normalized.split("/").filter(Boolean).pop() || "";
}

function markdownDestination(text, start, escapedOuter = false) {
  let depth = 1, angle = false, quote = null;
  for (let index = start; index < text.length; index++) {
    const char = text[index];
    if (char === "\n") return null;
    if (char === "\\") {
      if (escapedOuter && depth === 1 && text[index + 1] === ")") {
        return { target: text.slice(start, index), end: index + 2 };
      }
      index++;
      continue;
    }
    if (quote) {
      if (char === quote) quote = null;
      continue;
    }
    if (!angle && (char === '"' || char === "'") && index > start && /\s/.test(text[index - 1])) {
      quote = char;
      continue;
    }
    if (char === "<" && index === start) angle = true;
    else if (char === ">") angle = false;
    else if (!angle && char === "(") depth++;
    else if (!angle && char === ")" && --depth === 0) {
      return { target: text.slice(start, index), end: index + 1 };
    }
  }
  return null;
}

function resolveMarkdownLink(target, generatedFiles) {
  let trimmed = target.trim();
  if (trimmed.startsWith("<")) {
    const end = trimmed.indexOf(">");
    if (end < 0) return null;
    trimmed = trimmed.slice(1, end);
  } else {
    trimmed = trimmed.replace(/\s+(?:"(?:\\.|[^"\n])*"|'(?:\\.|[^'\n])*')\s*$/, "");
  }
  trimmed = trimmed.replace(/\\([()[\] ])/g, "$1");

  if (/^(sandbox:\/+|\/mnt\/data\/)/i.test(trimmed)) {
    const targetName = normalizedBasename(trimmed);
    let path = trimmed.replace(/^sandbox:/i, "");
    try { path = decodeURIComponent(path); } catch (_) {}
    const parts = [];
    path.split("/").forEach((part) => {
      if (part === "..") parts.pop();
      else if (part && part !== ".") parts.push(part);
    });
    path = "/" + parts.join("/");
    if (!path.startsWith("/mnt/data/") || /[\x00-\x1f\\]/.test(path)) return null;
    const exact = generatedFiles.filter((file) => file.sandbox_path === path);
    let unique = [...new Map(exact.map(file => [file.id || file.url, file])).values()];
    // Azure can publish container_file_citation metadata before it exposes the
    // sandbox path. If the basename uniquely identifies a retained live file,
    // let the checkpoint link become downloadable immediately rather than
    // waiting for the final assistant message.
    if (!unique.length && targetName) {
      const byName = generatedFiles.filter((file) =>
        normalizedBasename(file.filename || file.sandbox_path || "") === targetName
      );
      unique = [...new Map(byName.map(file => [file.id || file.url, file])).values()];
    }
    const generated = unique.length === 1 ? unique[0] : null;

    if (!generated) return { href: "#", isDownload: true,
      filename: targetName, sandboxPath: path };

    return {
      href: generated.url,
      isDownload: true,
      filename: generated.filename,
    };
  }

  if (/^https?:\/\//i.test(trimmed)) {
    return {
      href: trimmed,
      isDownload: false,
      filename: null,
    };
  }

  return null;
}


function applyCitationMarkers(text, citations = []) {
  if (!Array.isArray(citations) || !citations.length) return text;

  const markers = [];
  const seen = new Set();
  citations.forEach((citation) => {
    const endIndex = Number(citation.end_index);
    const sourceIndex = Number(citation.source_index);
    const url = String(citation.url || "");
    if (
      !Number.isInteger(endIndex) ||
      endIndex < 0 ||
      endIndex > text.length ||
      !Number.isInteger(sourceIndex) ||
      sourceIndex < 1 ||
      !/^https?:\/\//i.test(url)
    ) {
      return;
    }

    const key = `${endIndex}:${sourceIndex}`;
    if (seen.has(key)) return;
    seen.add(key);
    markers.push({ endIndex, sourceIndex, url });
  });

  markers.sort((a, b) => b.endIndex - a.endIndex || b.sourceIndex - a.sourceIndex);
  let result = text;
  markers.forEach((marker) => {
    const safeUrl = encodeURI(marker.url)
      .replace(/\(/g, "%28")
      .replace(/\)/g, "%29");
    const token = ` [${marker.sourceIndex}](${safeUrl})`;
    result = result.slice(0, marker.endIndex) + token + result.slice(marker.endIndex);
  });
  return result;
}

function appendInlineMarkdown(
  container,
  text,
  generatedFiles,
  { allowLinks = true } = {}
) {
  if (!text) return;

  const tokenPattern =
    /(\\\([^\n]*?\\\)|\$\$[^\n]*?\$\$|\\\[[^\n]*?\\\]|\$[^$\n]+?\$|`[^`\n]+`|\[([^\]\n]+)\](?:\(|\\\((?=sandbox:))()|\*\*([^*\n]+)\*\*|\*([^*\n]+)\*)/gi;

  let cursor = 0;
  let match;

  while ((match = tokenPattern.exec(text)) !== null) {
    if (match[2] !== undefined) {
      const destination = markdownDestination(text, tokenPattern.lastIndex, match[0].endsWith("\\("));
      if (destination) {
        match[0] = text.slice(match.index, destination.end);
        match[3] = destination.target;
        tokenPattern.lastIndex = destination.end;
      }
    }
    appendPlainText(container, text.slice(cursor, match.index));
    const token = match[0];

    if (
      token.startsWith("\\(") ||
      token.startsWith("\\[") ||
      token.startsWith("$")
    ) {
      appendPlainText(container, token);
    } else if (token.startsWith("`")) {
      const inlineCode = document.createElement("code");
      inlineCode.className = "inline-code";
      inlineCode.textContent = token.slice(1, -1);
      container.appendChild(inlineCode);
    } else if (token.startsWith("[") && allowLinks) {
      const labelText = match[2];
      const target = match[3];
      const resolved = resolveMarkdownLink(target, generatedFiles);

      if (resolved) {
        const link = document.createElement("a");
        const citationLink = /^\d+$/.test(labelText);
        link.className = resolved.isDownload
          ? "message-link message-download-link"
          : citationLink
            ? "message-link message-citation-link"
            : "message-link";
        link.href = resolved.href;
        if (resolved.sandboxPath) {
          link.dataset.sandboxPath = resolved.sandboxPath;
          link.title = "This generated file is still being saved";
        }

        if (resolved.isDownload) {
          link.download = resolved.filename || "";
        } else {
          link.target = "_blank";
          link.rel = "noopener noreferrer";
        }

        appendInlineMarkdown(link, labelText, generatedFiles, {
          allowLinks: false,
        });
        container.appendChild(link);
      } else {
        appendPlainText(container, token);
      }
    } else if (token.startsWith("**")) {
      const strong = document.createElement("strong");
      appendInlineMarkdown(strong, match[4], generatedFiles, {
        allowLinks,
      });
      container.appendChild(strong);
    } else if (token.startsWith("*")) {
      const emphasis = document.createElement("em");
      appendInlineMarkdown(emphasis, match[5], generatedFiles, {
        allowLinks,
      });
      container.appendChild(emphasis);
    } else {
      appendPlainText(container, token);
    }

    cursor = tokenPattern.lastIndex;
  }

  appendPlainText(container, text.slice(cursor));
}

function createCodeBlock(language, codeText) {
  const wrapper = document.createElement("div");
  wrapper.className = "code-block";

  const header = document.createElement("div");
  header.className = "code-block-header";

  const label = document.createElement("span");
  label.className = "code-language";
  label.textContent = language || "code";

  const copyButton = document.createElement("button");
  copyButton.className = "code-copy-button";
  copyButton.type = "button";
  copyButton.textContent = "Copy";
  copyButton.addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText(codeText);
      copyButton.textContent = "Copied";
      setTimeout(() => {
        copyButton.textContent = "Copy";
      }, 1400);
    } catch (_) {
      showToast("Could not copy code");
    }
  });

  const pre = document.createElement("pre");
  const code = document.createElement("code");
  code.className = `language-${(language || "code").toLowerCase()}`;
  code.textContent = codeText;
  pre.appendChild(code);

  header.append(label, copyButton);
  wrapper.append(header, pre);
  return wrapper;
}

function splitMarkdownTableRow(line) {
  const row = line.trim();
  const cells = [];
  let cell = "";
  let lastSeparator = -1;

  for (let index = 0; index < row.length; index += 1) {
    const character = row[index];
    if (character === "\\" && index + 1 < row.length) {
      // Escaped pipes belong to the cell, including inside inline code.
      // Consume other escape pairs together so an escaped backslash does not
      // accidentally escape the following column separator.
      cell += row[index + 1] === "|" ? "|" : row.slice(index, index + 2);
      index += 1;
    } else if (character === "|") {
      cells.push(cell.trim());
      cell = "";
      lastSeparator = index;
    } else {
      cell += character;
    }
  }

  if (lastSeparator < 0) return null;
  cells.push(cell.trim());
  if (row.startsWith("|")) cells.shift();
  if (lastSeparator === row.length - 1) cells.pop();
  return cells;
}

function markdownTableHeader(headerLine, delimiterLine) {
  if (delimiterLine === undefined) return null;
  const headers = splitMarkdownTableRow(headerLine);
  const delimiters = splitMarkdownTableRow(delimiterLine);
  if (
    !headers?.length ||
    headers.length !== delimiters?.length ||
    !delimiters.every((cell) => /^:?-+:?$/.test(cell))
  ) {
    return null;
  }
  return {
    headers,
    alignments: delimiters.map((cell) =>
      cell.endsWith(":") ? (cell.startsWith(":") ? "center" : "right") : "left"
    ),
  };
}

function createMarkdownTable({ headers, alignments }, rows, generatedFiles) {
  const wrapper = document.createElement("div");
  wrapper.className = "markdown-table-wrapper";
  wrapper.tabIndex = 0;
  wrapper.setAttribute("role", "region");
  wrapper.setAttribute("aria-label", "Table, scroll horizontally for more columns");

  const table = document.createElement("table");
  table.className = "markdown-table";
  const head = document.createElement("thead");
  const body = document.createElement("tbody");

  function appendRow(section, cells, header = false) {
    const row = document.createElement("tr");
    headers.forEach((_, index) => {
      const cell = document.createElement(header ? "th" : "td");
      if (header) cell.scope = "col";
      cell.style.textAlign = alignments[index];
      appendInlineMarkdown(cell, cells[index] || "", generatedFiles);
      row.appendChild(cell);
    });
    section.appendChild(row);
  }

  appendRow(head, headers, true);
  rows.forEach((cells) => appendRow(body, cells));
  table.append(head, body);
  wrapper.appendChild(table);
  return wrapper;
}

function renderMarkdownBlocks(container, text, generatedFiles) {
  const lines = text.replace(/\r\n?/g, "\n").split("\n");
  let paragraphLines = [];
  let activeList = null;
  let activeListType = null;
  let quoteLines = [];

  function flushParagraph() {
    if (!paragraphLines.length) return;

    const paragraph = document.createElement("p");
    paragraph.className = "markdown-paragraph";

    paragraphLines.forEach((line, index) => {
      if (index > 0) paragraph.appendChild(document.createElement("br"));
      appendInlineMarkdown(paragraph, line, generatedFiles);
    });

    container.appendChild(paragraph);
    paragraphLines = [];
  }

  function flushList() {
    if (!activeList) return;
    container.appendChild(activeList);
    activeList = null;
    activeListType = null;
  }

  function flushQuote() {
    if (!quoteLines.length) return;

    const quote = document.createElement("blockquote");
    quote.className = "markdown-blockquote";

    quoteLines.forEach((line, index) => {
      if (index > 0) quote.appendChild(document.createElement("br"));
      appendInlineMarkdown(quote, line, generatedFiles);
    });

    container.appendChild(quote);
    quoteLines = [];
  }

  function flushAll() {
    flushParagraph();
    flushList();
    flushQuote();
  }

  for (let lineIndex = 0; lineIndex < lines.length; lineIndex += 1) {
    const rawLine = lines[lineIndex];
    const line = rawLine.replace(/\s+$/, "");
    const trimmedLine = line.trim();

    if (trimmedLine === "\\[" || trimmedLine === "$$") {
      const closingDelimiter = trimmedLine === "\\[" ? "\\]" : "$$";
      const mathLines = [];
      let closingIndex = lineIndex + 1;

      while (
        closingIndex < lines.length &&
        lines[closingIndex].trim() !== closingDelimiter
      ) {
        mathLines.push(lines[closingIndex]);
        closingIndex += 1;
      }

      if (closingIndex < lines.length) {
        flushAll();
        const mathBlock = document.createElement("div");
        mathBlock.className = "markdown-math-block";
        mathBlock.textContent =
          `${trimmedLine}\n${mathLines.join("\n")}\n${closingDelimiter}`;
        container.appendChild(mathBlock);
        lineIndex = closingIndex;
        continue;
      }
    }

    if (!trimmedLine) {
      flushAll();
      continue;
    }

    const tableHeader = markdownTableHeader(line, lines[lineIndex + 1]);
    if (tableHeader) {
      flushAll();
      const rows = [];
      lineIndex += 1;
      while (lineIndex + 1 < lines.length) {
        const nextLine = lines[lineIndex + 1];
        // A new block ends the table, even if its text contains a pipe.
        if (/^\s*(?:#{1,6}\s|>|[-+*]\s|\d+[.)]\s|`{3,}|~{3,})/.test(nextLine)) {
          break;
        }
        const cells = splitMarkdownTableRow(nextLine);
        if (!cells) break;
        rows.push(cells);
        lineIndex += 1;
      }
      container.appendChild(createMarkdownTable(tableHeader, rows, generatedFiles));
      continue;
    }

    const headingMatch = /^(#{1,6})\s+(.+)$/.exec(line);
    if (headingMatch) {
      flushAll();
      const level = Math.min(headingMatch[1].length, 6);
      const heading = document.createElement(`h${level}`);
      heading.className = `markdown-heading markdown-heading-${level}`;
      appendInlineMarkdown(heading, headingMatch[2], generatedFiles);
      container.appendChild(heading);
      continue;
    }

    if (/^\s*((-\s*){3,}|(\*\s*){3,}|(_\s*){3,})$/.test(line)) {
      flushAll();
      const rule = document.createElement("hr");
      rule.className = "markdown-rule";
      container.appendChild(rule);
      continue;
    }

    const unorderedMatch = /^\s*[-+*]\s+(.+)$/.exec(line);
    if (unorderedMatch) {
      flushParagraph();
      flushQuote();

      if (!activeList || activeListType !== "ul") {
        flushList();
        activeList = document.createElement("ul");
        activeList.className = "markdown-list";
        activeListType = "ul";
      }

      const item = document.createElement("li");
      appendInlineMarkdown(item, unorderedMatch[1], generatedFiles);
      activeList.appendChild(item);
      continue;
    }

    const orderedMatch = /^\s*\d+[.)]\s+(.+)$/.exec(line);
    if (orderedMatch) {
      flushParagraph();
      flushQuote();

      if (!activeList || activeListType !== "ol") {
        flushList();
        activeList = document.createElement("ol");
        activeList.className = "markdown-list";
        activeListType = "ol";
      }

      const item = document.createElement("li");
      appendInlineMarkdown(item, orderedMatch[1], generatedFiles);
      activeList.appendChild(item);
      continue;
    }

    const quoteMatch = /^\s*>\s?(.*)$/.exec(line);
    if (quoteMatch) {
      flushParagraph();
      flushList();
      quoteLines.push(quoteMatch[1]);
      continue;
    }

    flushList();
    flushQuote();
    paragraphLines.push(line);
  }

  flushAll();
}

function renderCodeAwareContent(container, text, generatedFiles = []) {
  container.classList.add("markdown-rendered");

  // Treat an unfinished fence as code while a response is streaming too.
  const fencePattern = /(```|~~~)([A-Za-z0-9_+#.\-]*)\r?\n([\s\S]*?)(?:\1|$)/g;
  let cursor = 0;
  let match;

  while ((match = fencePattern.exec(text)) !== null) {
    renderMarkdownBlocks(
      container,
      text.slice(cursor, match.index),
      generatedFiles
    );

    const language = match[2] || "code";
    const codeText = match[3].replace(/\r?\n$/, "");
    container.appendChild(createCodeBlock(language, codeText));
    cursor = fencePattern.lastIndex;
  }

  renderMarkdownBlocks(container, text.slice(cursor), generatedFiles);
  scheduleMathTypeset(container);
}

function formatDuration(seconds) {
  const value = Number(seconds);
  if (!Number.isFinite(value) || value < 0) return "";
  if (value < 10) return `${value.toFixed(1)}s`;
  return `${Math.round(value)}s`;
}

function reasoningPanelElement(metadata = {}, streaming = false) {
  const summaryText = metadata.reasoning_summary || "";
  const activities = metadata.activities || [];
  const hasDetails = Boolean(summaryText || activities.length || streaming);
  if (!hasDetails) return null;

  const details = document.createElement("details");
  details.className = "reasoning-panel";
  details.open = streaming;

  const header = document.createElement("summary");
  header.className = "reasoning-header";

  const spinner = document.createElement("span");
  spinner.className = "reasoning-spinner";
  spinner.textContent = "✦";

  const label = document.createElement("span");
  label.className = "reasoning-label";
  const duration = formatDuration(metadata.duration_seconds);
  label.textContent = streaming
    ? "Thinking"
    : duration
      ? `Reasoned for ${duration}`
      : "Reasoning summary";

  header.append(spinner, label);

  const body = document.createElement("div");
  body.className = "reasoning-body";

  const summary = document.createElement("div");
  summary.className = "reasoning-summary";
  summary.textContent = summaryText;
  if (!summaryText) summary.classList.add("hidden");

  const activityList = document.createElement("div");
  activityList.className = "reasoning-activities";
  activities.forEach((activity) => {
    const item = document.createElement("div");
    item.className = "reasoning-activity";
    item.textContent = activity;
    activityList.appendChild(item);
  });

  body.append(summary, activityList);
  details.append(header, body);

  return {
    element: details,
    label,
    spinner,
    summary,
    activityList,
  };
}

function addStreamingAssistant() {
  const row = document.createElement("div");
  row.className = "message-row assistant streaming-message";
  row.dataset.streaming = "true";

  const inner = document.createElement("div");
  inner.className = "message-inner streaming-message-inner";

  const panel = reasoningPanelElement({}, true);
  const content = document.createElement("div");
  content.className = "message-content streaming-answer";

  inner.append(panel.element, content);
  row.appendChild(inner);
  el.messages.appendChild(row);

  const state = {
    row,
    panel,
    content,
    answerText: "",
    reasoningText: "",
    activities: new Set(),
    generatedFiles: [],
    startedAt: performance.now(),
    renderQueued: false,
    statusLabel: "Thinking",
  };

  state.timer = setInterval(() => {
    const seconds = (performance.now() - state.startedAt) / 1000;
    state.panel.label.textContent =
      `${state.statusLabel} · ${formatDuration(seconds)}`;
  }, 100);

  scrollToBottom();
  return state;
}

function scheduleStreamingAnswerRender(streaming) {
  if (streaming.renderQueued) return;
  streaming.renderQueued = true;
  requestAnimationFrame(() => {
    streaming.renderQueued = false;
    if (!streaming.row.isConnected) return;
    clearMathTypeset(streaming.content);
    streaming.content.innerHTML = "";
    renderCodeAwareContent(streaming.content, streaming.answerText, streaming.generatedFiles || []);
    scrollToBottom();
  });
}

function updateStreamingStatus(streaming, label) {
  streaming.statusLabel = label || "Thinking";
  const seconds = (performance.now() - streaming.startedAt) / 1000;
  streaming.panel.label.textContent =
    `${streaming.statusLabel} · ${formatDuration(seconds)}`;
}

function appendStreamingReasoning(streaming, delta) {
  streaming.reasoningText += delta;
  streaming.panel.summary.textContent = streaming.reasoningText;
  streaming.panel.summary.classList.remove("hidden");
  scrollToBottom();
}

function setStreamingReasoning(streaming, text) {
  if (streaming.panel.summary.textContent === (text || "")) return;
  streaming.reasoningText = text || "";
  streaming.panel.summary.textContent = streaming.reasoningText;
  streaming.panel.summary.classList.toggle("hidden", !streaming.reasoningText);
  scrollToBottom();
}

function addStreamingActivity(streaming, label) {
  if (!label || streaming.activities.has(label)) return;
  streaming.activities.add(label);

  const item = document.createElement("div");
  item.className = "reasoning-activity";
  item.textContent = label;
  streaming.panel.activityList.appendChild(item);
  scrollToBottom();
}

function finishStreamingAssistant(streaming) {
  clearInterval(streaming.timer);
  streaming.row.remove();
}

function detachGenerationViews() {
  state.generations.forEach((generation) => {
    if (!generation.view) return;
    clearInterval(generation.view.timer);
    generation.view = null;
  });
}

function attachGenerationView(generation) {
  if (
    !generation ||
    generation.conversationId !== state.activeConversationId ||
    !ACTIVE_GENERATION_STATUSES.has(generation.status)
  ) {
    return;
  }

  if (generation.view && document.body.contains(generation.view.row)) {
    return;
  }

  const streaming = addStreamingAssistant();
  streaming.row.dataset.conversationId = generation.conversationId;
  streaming.row.dataset.generationId = generation.id;
  const startedAt = Number(generation.started_at || generation.created_at);
  if (Number.isFinite(startedAt)) {
    const elapsedMs = Math.max(0, Date.now() - startedAt * 1000);
    streaming.startedAt = performance.now() - elapsedMs;
  }

  streaming.answerText = generation.assistantText || "";
  streaming.reasoningText = generation.reasoningText || "";
  streaming.activities = new Set();
  streaming.generatedFiles = mergeGeneratedFiles([], generation.generatedFiles || []);
  setStreamingReasoning(streaming, streaming.reasoningText);
  Array.from(generation.activities || []).forEach((label) =>
    addStreamingActivity(streaming, label)
  );
  updateStreamingStatus(
    streaming,
    generation.status_label || generation.statusLabel || "Thinking"
  );
  if (streaming.answerText) scheduleStreamingAnswerRender(streaming);
  generation.view = streaming;
}

function updateGenerationView(generation) {
  if (generation.conversationId !== state.activeConversationId) return;
  attachGenerationView(generation);
  const streaming = generation.view;
  if (!streaming) return;

  const answerChanged = streaming.answerText !== (generation.assistantText || "");
  const filesBefore = JSON.stringify(streaming.generatedFiles || []);
  streaming.answerText = generation.assistantText || "";
  streaming.generatedFiles = mergeGeneratedFiles(
    streaming.generatedFiles || [], generation.generatedFiles || []
  );
  const filesChanged = filesBefore !== JSON.stringify(streaming.generatedFiles || []);
  setStreamingReasoning(streaming, generation.reasoningText || "");
  Array.from(generation.activities || []).forEach((label) =>
    addStreamingActivity(streaming, label)
  );
  updateStreamingStatus(
    streaming,
    generation.status_label || generation.statusLabel || "Thinking"
  );
  if (answerChanged || filesChanged) scheduleStreamingAnswerRender(streaming);
}


function safeHostname(url) {
  try {
    return new URL(url).hostname.replace(/^www\./, "");
  } catch (_) {
    return url;
  }
}

function webResearchElement(metadata = {}) {
  const research = metadata.web_research || {};
  const sources = Array.isArray(research.sources) ? research.sources : [];
  const actions = Array.isArray(research.actions) ? research.actions : [];
  if (!research.used && !sources.length && !actions.length) return null;

  const details = document.createElement("details");
  details.className = "web-sources-panel";

  const summary = document.createElement("summary");
  summary.className = "web-sources-summary";

  const icon = document.createElement("span");
  icon.className = "web-sources-icon";
  icon.textContent = "◎";

  const label = document.createElement("span");
  const depth = "Web research";
  label.textContent = sources.length
    ? `${depth} · ${sources.length} source${sources.length === 1 ? "" : "s"}`
    : depth;

  summary.append(icon, label);

  const body = document.createElement("div");
  body.className = "web-sources-body";

  if (sources.length) {
    const sourceList = document.createElement("div");
    sourceList.className = "web-source-list";

    sources.forEach((source, position) => {
      const link = document.createElement("a");
      link.className = "web-source-card";
      link.href = source.url;
      link.target = "_blank";
      link.rel = "noopener noreferrer";

      const number = document.createElement("span");
      number.className = "web-source-number";
      number.textContent = String(source.index || position + 1);

      const text = document.createElement("span");
      text.className = "web-source-text";

      const title = document.createElement("span");
      title.className = "web-source-title";
      title.textContent = source.title || safeHostname(source.url);

      const domain = document.createElement("span");
      domain.className = "web-source-domain";
      domain.textContent = safeHostname(source.url);

      text.append(title, domain);

      if (source.snippet) {
        const snippet = document.createElement("span");
        snippet.className = "web-source-snippet";
        snippet.textContent = source.snippet;
        text.appendChild(snippet);
      }

      link.append(number, text);
      sourceList.appendChild(link);
    });

    body.appendChild(sourceList);
  }

  if (actions.length) {
    const actionDetails = document.createElement("details");
    actionDetails.className = "web-actions-details";
    const actionSummary = document.createElement("summary");
    actionSummary.textContent = `${actions.length} research action${actions.length === 1 ? "" : "s"}`;
    const actionList = document.createElement("div");
    actionList.className = "web-action-list";

    actions.forEach((action) => {
      const item = document.createElement("div");
      item.className = "web-action-item";
      if (action.type === "search") {
        item.textContent = `Search: ${action.query || "web query"}`;
      } else if (action.type === "open_page") {
        item.textContent = `Opened: ${action.url || "page"}`;
      } else if (action.type === "find_in_page") {
        item.textContent = `Found in page: ${action.pattern || "text"}`;
      } else {
        item.textContent = action.type || "Web action";
      }
      actionList.appendChild(item);
    });

    actionDetails.append(actionSummary, actionList);
    body.appendChild(actionDetails);
  }

  details.append(summary, body);
  return details;
}

function makeMessageAction(label, title, handler) {
  const button = document.createElement("button");
  button.className = "message-action";
  button.type = "button";
  button.textContent = label;
  button.title = title;
  button.addEventListener("click", handler);
  return button;
}

function messageElement(message, temporary = false) {
  const row = document.createElement("div");
  row.className = `message-row ${message.role}`;
  row.dataset.messageId = message.id || "";
  row.dataset.conversationId = message.conversation_id || state.activeConversationId || "";
  if (message.metadata?.error) row.classList.add("error");
  if (message.metadata?.stopped) row.classList.add("stopped");
  if (temporary) row.dataset.temporary = "true";

  const inner = document.createElement("div");
  inner.className = "message-inner";

  const content = document.createElement("div");
  content.className = "message-content";
  const generated = message.metadata?.generated_files || [];

  if (message.role === "assistant") {
    const reasoningPanel = reasoningPanelElement(message.metadata || {});
    if (reasoningPanel) inner.appendChild(reasoningPanel.element);
    const citedContent = applyCitationMarkers(
      message.content,
      message.metadata?.web_research?.citations || []
    );
    renderCodeAwareContent(content, citedContent, generated);
  } else {
    content.textContent = message.content;
  }

  inner.appendChild(content);

  if (message.metadata?.stopped) {
    const stopped = document.createElement("div");
    stopped.className = "stopped-label";
    stopped.textContent = "Generation stopped";
    inner.appendChild(stopped);
  }

  const captureState = message.metadata?.file_capture;
  if (captureState && ["pending", "saving", "retrying", "unavailable"].includes(captureState.status)) {
    const progress = document.createElement("p");
    progress.className = "file-capture-progress file-recovery-status";
    progress.setAttribute("role", "status");
    progress.textContent = fileCaptureLabel(captureState);
    inner.appendChild(progress);
  }
  if (message.metadata?.file_errors?.length && !captureState) {
    const warning = document.createElement("p");
    warning.className = "file-recovery-status file-retention-warning";
    warning.textContent = "Some files could not be saved. Click their download links to try recovery.";
    inner.appendChild(warning);
  }
  if (message.role === 'assistant' && !temporary && message.id &&
      (captureState || message.metadata?.file_errors?.length)) {
    inner.appendChild(fileStatusElement(message, row.dataset.conversationId));
  }
  if (message.metadata?.diagnostics_url) {
    const diagnostics = document.createElement("a");
    diagnostics.className = "message-action";
    diagnostics.href = message.metadata.diagnostics_url;
    diagnostics.textContent = "Request diagnostics";
    diagnostics.download = "";
    inner.appendChild(diagnostics);
  }

  const pendingWorkspace = message.metadata?.workspace_sources || [];
  if (generated.length || pendingWorkspace.length) {
    const workspace = generated.filter(file => ["workspace", "input_copy"].includes(file.kind));
    const outputs = generated.filter(file => !workspace.includes(file));
    const fileLinks = (files, needsRetrieval = false) => {
      const links = document.createElement("div");
      links.className = "generated-files";
      files.forEach(file => {
        const link = document.createElement("a");
        link.className = "generated-file";
        link.href = file.url;
        if (needsRetrieval) link.dataset.sourceUrl = file.url;
        link.textContent = `⬇ ${file.filename}${file.kind === "input_copy" ? " (input copy)" : ""}`;
        links.appendChild(link);
      });
      return links;
    };
    if (outputs.length) content.appendChild(fileLinks(outputs));
    if (workspace.length || pendingWorkspace.length) {
      const details = document.createElement("details");
      details.className = "workspace-files";
      const summary = document.createElement("summary");
      summary.textContent = `Workspace files (${workspace.length + pendingWorkspace.length})`;
      details.appendChild(summary);
      const description = document.createElement("p");
      description.textContent = "These can include extracted inputs and unfinished work. Their presence does not mean the task completed.";
      details.appendChild(description);
      details.appendChild(fileLinks(workspace));
      if (pendingWorkspace.length) {
        const pending = document.createElement("p");
        pending.className = "file-recovery-status";
        pending.textContent = fileCaptureActive(captureState)
          ? "These files are being saved. Their download links will update automatically."
          : "These files have saved source references but no local copy. Download them while the provider sandbox is available:";
        details.appendChild(pending);
        details.appendChild(fileLinks(pendingWorkspace, true));
      }
      content.appendChild(details);
    }
  }

  if (message.role === "assistant") {
    const webResearch = webResearchElement(message.metadata || {});
    if (webResearch) inner.appendChild(webResearch);
  }

  if (!temporary && message.id) {
    const actions = document.createElement("div");
    actions.className = "message-actions";

    if (message.role === "user") {
      actions.appendChild(
        makeMessageAction("Edit", "Edit and resend from here", () =>
          startInlineEdit(row, message)
        )
      );
    } else if (message.role === "assistant" && !message.metadata?.error) {
      actions.appendChild(
        makeMessageAction(
          "Regenerate",
          "Regenerate with the currently selected model",
          () => regenerateMessage(message)
        )
      );
    }

    actions.appendChild(
      makeMessageAction("Branch", "Start a new chat from here", () =>
        branchFromMessage(message)
      )
    );
    actions.appendChild(
      makeMessageAction("Copy", "Copy message", () =>
        copyMessage(message.content)
      )
    );
    actions.appendChild(
      makeMessageAction("Delete", "Delete this message and everything after it", () =>
        deleteFromMessage(message)
      )
    );

    inner.appendChild(actions);
  }

  row.appendChild(inner);
  return row;
}

// Following the newest output is an explicit viewport state, not a side effect
// of a status refresh. Preserve it across re-renders and conversation switches.
let followLatest = true;
let viewportRestoring = false;
let viewportFrame = 0;
let openConversationRequest = 0;
const conversationScroll = new Map();
const jumpLatest = document.createElement("button");
jumpLatest.type = "button";
jumpLatest.className = "jump-latest hidden";
jumpLatest.textContent = "↓ Jump to latest";
el.messages.after(jumpLatest);
function updateJumpLatest() {
  jumpLatest.classList.toggle("hidden", followLatest);
}
jumpLatest.addEventListener("click", () => {
  followLatest = true;
  updateJumpLatest();
  scrollToBottom();
});
el.messages.addEventListener("wheel", (event) => {
  if (event.deltaY < 0) { followLatest = false; updateJumpLatest(); }
}, { passive: true });
el.messages.addEventListener("scroll", () => {
  if (viewportRestoring) return;
  followLatest = el.messages.scrollHeight - el.messages.clientHeight - el.messages.scrollTop < 48;
  updateJumpLatest();
}, { passive: true });
el.messages.addEventListener("click", async (event) => {
  const link = event.target.closest("a[data-sandbox-path], a[data-source-url]");
  if (!link) return;
  event.preventDefault();
  if (link.dataset.recovering) return;
  const row = link.closest(".message-row");
  if (!row?.dataset.messageId) {
    if (!row?.dataset.generationId || !link.dataset.sandboxPath) {
      showToast("This file is still being prepared.");
      return;
    }
    const status = link.nextElementSibling?.classList.contains("file-recovery-status")
      ? link.nextElementSibling : document.createElement("span");
    status.className = "file-recovery-status";
    status.setAttribute("role", "status");
    status.textContent = " Checking Azure for this file…";
    link.after(status);
    link.dataset.recovering = "true";
    try {
      const result = await api(`/api/generations/${row.dataset.generationId}/files/recover`, {
        method: "POST", body: JSON.stringify({ sandbox_path: link.dataset.sandboxPath }),
      });
      link.href = result.url;
      link.download = result.filename;
      const generation = state.generations.get(row.dataset.generationId);
      if (generation) {
        generation.generatedFiles = mergeGeneratedFiles(generation.generatedFiles || [], [result]);
        if (generation.view) {
          generation.view.generatedFiles = mergeGeneratedFiles(generation.view.generatedFiles || [], [result]);
          scheduleStreamingAnswerRender(generation.view);
        }
      }
      delete link.dataset.sandboxPath;
      status.textContent = " Saved. Downloading…";
      link.click();
    } catch (error) {
      status.textContent = ` ${error.message}`;
    } finally {
      delete link.dataset.recovering;
    }
    return;
  }
  const status = link.nextElementSibling?.classList.contains("file-recovery-status")
    ? link.nextElementSibling : document.createElement("span");
  status.className = "file-recovery-status";
  status.setAttribute("role", "status");
  status.textContent = " Retrieving file…";
  link.after(status);
  link.dataset.recovering = "true";
  try {
    const result = link.dataset.sourceUrl
      ? await api(`${link.dataset.sourceUrl}?message_id=${encodeURIComponent(row.dataset.messageId)}`)
      : await api(`/api/conversations/${row.dataset.conversationId}/messages/${row.dataset.messageId}/files/recover`, {
      method: "POST", body: JSON.stringify({ sandbox_path: link.dataset.sandboxPath }),
    });
    link.href = result.url;
    link.download = result.filename;
    const message = state.activeConversation?.id === row.dataset.conversationId
      ? state.activeConversation.messages.find(item => item.id === row.dataset.messageId) : null;
    if (message) {
      message.metadata ||= {};
      const files = message.metadata.generated_files ||= [];
      const existing = files.find(item => item.id === result.id && result.id);
      if (existing) Object.assign(existing, result);
      else files.push(result);
      if (result.source_reference_id) message.metadata.workspace_sources =
        (message.metadata.workspace_sources || []).filter(item => item.id !== result.source_reference_id);
      message.metadata.file_errors = (message.metadata.file_errors || []).filter(
        error => error.filename !== result.sandbox_path && error.filename !== result.filename);
      if (!message.metadata.file_errors.length) row.querySelector(".file-retention-warning")?.remove();
    }
    delete link.dataset.sandboxPath;
    delete link.dataset.sourceUrl;
    status.textContent = " Saved. Downloading…";
    link.click();
    row.querySelector('.file-status[open] > button')?.click();
  } catch (error) {
    status.textContent = ` ${error.message} Click the link to retry.`;
  } finally {
    delete link.dataset.recovering;
  }
});

function renderMessages(messages) {
  const top = el.messages.scrollTop;
  viewportRestoring = true;
  detachGenerationViews();
  clearMathTypeset(el.messages);
  el.messages.innerHTML = "";
  if (!messages.length) renderEmpty();
  else messages.forEach((message) => el.messages.appendChild(messageElement(message)));
  el.messages.scrollTop = followLatest ? el.messages.scrollHeight : top;
  cancelAnimationFrame(viewportFrame);
  const conversationId = state.activeConversationId;
  viewportFrame = requestAnimationFrame(() => {
    if (conversationId === state.activeConversationId) {
      el.messages.scrollTop = followLatest ? el.messages.scrollHeight : top;
    }
    viewportRestoring = false;
    updateJumpLatest();
  });
}

function scrollToBottom() {
  if (!followLatest) return;
  const conversationId = state.activeConversationId;
  requestAnimationFrame(() => {
    if (followLatest && conversationId === state.activeConversationId) {
      el.messages.scrollTop = el.messages.scrollHeight;
    }
  });
}

function renderPendingFiles() {
  el.pendingFiles.innerHTML = "";
  state.pendingAttachments.forEach((attachment) => {
    const chip = document.createElement("div");
    chip.className = "pending-file";

    const name = document.createElement("span");
    name.textContent = attachment.original_name;

    const remove = document.createElement("button");
    remove.textContent = "×";
    remove.title = "Remove from next message";
    remove.addEventListener("click", () => {
      setPendingAttachments(
        state.pendingAttachments.filter((item) => item.id !== attachment.id)
      );
    });

    chip.append(name, remove);
    el.pendingFiles.appendChild(chip);
  });
}

function setPendingAttachments(attachments, conversationId = state.activeConversationId) {
  if (conversationId) {
    state.pendingAttachmentsByConversation.set(conversationId, attachments);
  }
  if (state.activeConversationId === conversationId) {
    state.pendingAttachments = attachments;
    renderPendingFiles();
  }
}

function renderProjectContext() {
  let project = state.activeConversation?.project || null;
  let files = state.activeConversation?.project_files || [];

  if (!project &&
      state.activeProjectFilter !== "all" &&
      state.activeProjectFilter !== "general") {
    project = projectById(state.activeProjectFilter);
  }

  if (!project) {
    el.projectContext.classList.add("hidden");
    el.activeProjectBadge.classList.add("hidden");
    return;
  }

  const activeFileCount = files.length
    ? files.filter((file) => file.is_active).length
    : project.active_file_count || 0;

  el.projectContext.classList.remove("hidden");
  el.projectContext.textContent =
    `${project.name} · ${activeFileCount} active project file${
      activeFileCount === 1 ? "" : "s"
    }`;

  el.activeProjectBadge.classList.remove("hidden");
  el.activeProjectBadge.textContent = project.name;
  el.activeProjectBadge.title = "Open project settings";
  el.activeProjectBadge.onclick = () => openProjectModal(project.id);
}

function applyGenerationEvent(generation, event) {
  if (event.type === "snapshot") {
    const saved = event.snapshot;
    Object.assign(generation, saved, { lastSequence: Number(saved.last_sequence || 0),
      assistantText: saved.assistant_text || "", reasoningText: saved.reasoning_summary || "",
      activities: new Set(saved.activities || []),
      generatedFiles: mergeGeneratedFiles(generation.generatedFiles || [], saved.generated_files || []) });
    updateGenerationView(generation);
    return;
  }
  if (Number(event.sequence || 0) > 0 && Number(event.sequence) <= (generation.lastSequence || 0)) return;
  generation.lastSequence = Math.max(
    generation.lastSequence || 0,
    Number(event.sequence || 0)
  );

  switch (event.type) {
    case "started":
      generation.status = "running";
      generation.started_at = event.started_at || generation.started_at;
      generation.status_label = event.label || "Thinking";
      if (
        event.user_message &&
        generation.conversationId === state.activeConversationId &&
        !el.messages.querySelector(
          `[data-message-id="${event.user_message.id}"]`
        )
      ) {
        if (el.messages.querySelector(".welcome")) el.messages.innerHTML = "";
        el.messages.appendChild(messageElement(event.user_message));
      }
      break;

    case "status":
      generation.status_label = event.label || "Thinking";
      break;

    case "reasoning_delta":
      generation.reasoningText += event.delta || "";
      break;

    case "reasoning_done":
      generation.reasoningText = event.text || "";
      break;

    case "activity":
      if (event.label) generation.activities.add(event.label);
      generation.status_label = event.label || generation.status_label;
      break;

    case "file_available":
      generation.generatedFiles = mergeGeneratedFiles(
        generation.generatedFiles || [], event.file ? [event.file] : []
      );
      break;

    case "output_snapshot":
      generation.assistantText = event.text || "";
      break;
    case "output_delta":
      generation.assistantText += event.delta || "";
      generation.status_label = "Writing response";
      break;

    case "done":
      generation.status = "completed";
      generation.status_label = event.status_label || "Completed";
      generation.completed_at = event.completed_at;
      generation.assistant_message_id = event.assistant_message?.id || null;
      break;

    case "cancelled":
      generation.status = "cancelled";
      generation.status_label = "Stopped";
      generation.completed_at = event.completed_at;
      generation.assistant_message_id = event.assistant_message?.id || null;
      break;

    case "error":
      generation.status = "failed";
      generation.status_label = "Failed";
      generation.completed_at = event.completed_at;
      generation.error = event.message || "The request failed";
      generation.assistant_message_id = event.assistant_message?.id || null;
      break;

    default:
      break;
  }

  updateGenerationView(generation);
  if (["started", "done", "cancelled", "error"].includes(event.type)) {
    renderConversations();
  }
  updateComposerState();
}

async function finalizeGeneration(generation) {
  if (generation.finalized || generation.finalizing) return;
  generation.finalizing = true;
  try {
  state.pendingGenerationConversations.delete(generation.conversationId);

  const wasActive = generation.conversationId === state.activeConversationId;
  await loadWorkspace();

  if (wasActive && state.activeConversationId === generation.conversationId) {
    await openConversation(generation.conversationId, {
      clearPending: false,
      markRead: true,
    });
  } else if (generation.status === "completed") {
    const conversation = state.conversations.find(
      (item) => item.id === generation.conversationId
    );
    showToast(`Response ready in "${conversation?.title || "another chat"}"`);
  } else if (generation.status === "failed") {
    showToast(generation.error || "A background response failed");
  }

  generation.finalized = true;
  updateComposerState();
  } finally { generation.finalizing = false; }
}

async function followGeneration(generation) {
  const controller = new AbortController();
  const connection = { controller, promise: null };
  state.generationConnections.set(generation.id, connection);

  connection.promise = (async () => {
    while (ACTIVE_GENERATION_STATUSES.has(generation.status)) {
      try {
        await streamEvents(
          `/api/generations/${generation.id}/stream?after=${generation.lastSequence || 0}`,
          async (event) => {
            applyGenerationEvent(generation, event);
            if (!ACTIVE_GENERATION_STATUSES.has(generation.status)) {
              await finalizeGeneration(generation);
            }
          },
          controller.signal
        );
      } catch (error) {
        if (error.name === "AbortError") return;
        try {
          const snapshot = await api(`/api/generations/${generation.id}`);
          registerGeneration(snapshot);
          generation = state.generations.get(generation.id);
          updateGenerationView(generation);
          if (!ACTIVE_GENERATION_STATUSES.has(generation.status)) {
            await finalizeGeneration(generation);
            return;
          }
        } catch (_) {
          await new Promise((resolve) => setTimeout(resolve, 800));
          continue;
        }
        await new Promise((resolve) => setTimeout(resolve, 500));
      }

      if (!ACTIVE_GENERATION_STATUSES.has(generation.status)) return;
      await new Promise((resolve) => setTimeout(resolve, 800));
    }
  })().finally(() => {
    if (state.generationConnections.get(generation.id) === connection) {
      state.generationConnections.delete(generation.id);
    }
  });
}

async function ensureGenerationConnection(generationId, conversationId) {
  let generation = state.generations.get(generationId);
  if (!generation) {
    try {
      const snapshot = await api(`/api/generations/${generationId}`);
      generation = registerGeneration({
        ...snapshot,
        conversation_id: snapshot.conversation_id || conversationId,
      });
    } catch (error) {
      console.warn("Could not restore generation status", error);
      return;
    }
  }

  updateGenerationView(generation);
  if (!ACTIVE_GENERATION_STATUSES.has(generation.status)) {
    await finalizeGeneration(generation);
    return;
  }
  if (!state.generationConnections.has(generation.id)) {
    followGeneration(generation);
  }
}

async function loadProjects() {
  state.projects = await api("/api/projects");
  renderProjects();
  renderProjectContext();
}

async function loadConversations() {
  state.conversations = await api("/api/conversations");
  renderConversations();
  await Promise.all(
    state.conversations
      .filter(
        (conversation) =>
          conversation.generation_id &&
          ACTIVE_GENERATION_STATUSES.has(conversation.generation_status)
      )
      .map((conversation) =>
        ensureGenerationConnection(
          conversation.generation_id,
          conversation.id
        )
      )
  );
  updateComposerState();
}

async function loadWorkspace() {
  await Promise.all([loadProjects(), loadConversations()]);
}

async function selectProjectFilter(filter) {
  state.activeProjectFilter = filter;
  renderProjects();
  renderConversations();

  if (filter !== "all" && filter !== "general") {
    applyProjectDefaults(projectById(filter));
  }

  const currentStillVisible = filteredConversations().some(
    (conversation) => conversation.id === state.activeConversationId
  );

  if (!currentStillVisible) {
    const first = filteredConversations()[0];
    if (first) {
      await openConversation(first.id);
    } else {
      state.activeConversationId = null;
      state.activeConversation = null;
      setPendingAttachments([]);
      renderEmpty();
      updateComposerState();
    }
  } else {
    renderProjectContext();
  }
}

async function createConversation() {
  if (conversationCreationPromise) return conversationCreationPromise;
  const request = ++openConversationRequest;
  if (state.activeConversationId) {
    conversationScroll.set(state.activeConversationId, { top: el.messages.scrollTop, follow: followLatest });
  }
  state.activeConversationId = null;
  state.activeConversation = null;
  setPendingAttachments([]);
  renderMessages([]);
  updateComposerState();
  const projectId =
    state.activeProjectFilter !== "all" &&
    state.activeProjectFilter !== "general"
      ? state.activeProjectFilter
      : null;

  conversationCreationPromise = (async () => {
    const conversation = await api("/api/conversations", {
      method: "POST",
      body: JSON.stringify({
        model_id: el.model.value || state.catalog?.default_model,
        project_id: projectId,
      }),
    });

    await loadWorkspace();
    if (request === openConversationRequest) {
      await openConversation(conversation.id);
      el.messageInput.focus();
    }
    return conversation.id;
  })();
  try {
    return await conversationCreationPromise;
  } finally {
    conversationCreationPromise = null;
  }
}

async function openConversation(
  id,
  { clearPending = true, markRead = true } = {}
) {
  const request = ++openConversationRequest;
  const switching = state.activeConversationId !== id;
  if (switching && state.activeConversationId) {
    conversationScroll.set(state.activeConversationId, { top: el.messages.scrollTop, follow: followLatest });
  }
  state.activeConversationId = id;
  setPendingAttachments(state.pendingAttachmentsByConversation.get(id) || [], id);
  updateComposerState();
  const conversation = await api(`/api/conversations/${id}`);
  if (state.activeConversationId !== id || request !== openConversationRequest) return;
  state.activeConversation = conversation;

  if (markRead) {
    await api(`/api/conversations/${id}/read`, { method: "POST" });
    if (state.activeConversationId !== id || request !== openConversationRequest) return;
    const summary = state.conversations.find((item) => item.id === id);
    if (summary) summary.unread = false;
  }

  refreshModelSelect(state.activeConversation.model_id);
  if (switching) {
    const saved = conversationScroll.get(id);
    followLatest = saved?.follow ?? true;
    // Render first, then restore the saved position in the new DOM.
    renderMessages(state.activeConversation.messages);
    if (saved && !saved.follow) {
      cancelAnimationFrame(viewportFrame);
      el.messages.scrollTop = saved.top;
      viewportFrame = requestAnimationFrame(() => {
        if (request === openConversationRequest) el.messages.scrollTop = saved.top;
        viewportRestoring = false;
        updateJumpLatest();
      });
    }
  } else renderMessages(state.activeConversation.messages);

  if (state.activeConversation.generation) {
    const generation = registerGeneration(
      state.activeConversation.generation
    );
    attachGenerationView(generation);
    ensureGenerationConnection(generation.id, id);
  }

  if (clearPending) {
    setPendingAttachments(state.pendingAttachmentsByConversation.get(id) || [], id);
  }
  renderConversations();
  renderProjectContext();
  updateComposerState();
  el.sidebar.classList.remove("open");
}

async function refreshActiveConversation() {
  if (!state.activeConversationId) return;
  await openConversation(state.activeConversationId, { clearPending: false });
}

let conversationCreationPromise = null;

async function ensureConversation() {
  // Multiple paste/drop events on the welcome screen share one new chat.
  if (conversationCreationPromise) return conversationCreationPromise;
  if (state.activeConversationId) return state.activeConversationId;
  return createConversation();
}

async function uploadFiles(fileList) {
  // Clipboard and drag data must be captured before the first await.
  const files = Array.from(fileList || []);
  if (!files.length) return;
  const upload = { conversationId: state.activeConversationId, count: files.length };
  state.attachmentUploads.add(upload);
  updateComposerState();

  try {
    const conversationId = upload.conversationId || await ensureConversation();
    upload.conversationId = conversationId;
    updateComposerState();
    const form = new FormData();
    files.forEach((file) => form.append("files", file));

    const attachments = await api(
      `/api/conversations/${conversationId}/attachments`,
      { method: "POST", body: form }
    );
    setPendingAttachments([
      ...(state.pendingAttachmentsByConversation.get(conversationId) || []),
      ...attachments,
    ], conversationId);
    showToast(
      `${attachments.length} file${attachments.length === 1 ? "" : "s"} attached` +
      (state.activeConversationId === conversationId ? "" : " to the original chat")
    );
  } finally {
    state.attachmentUploads.delete(upload);
    updateComposerState();
  }
}

function activeUploadCount() {
  return Array.from(state.attachmentUploads)
    .filter((upload) =>
      upload.conversationId === null || upload.conversationId === state.activeConversationId
    )
    .reduce((count, upload) => count + upload.count, 0);
}

function transferHasFiles(transfer) {
  return Boolean(transfer && (
    Array.from(transfer.types || []).includes("Files") ||
    Array.from(transfer.items || []).some((item) => item.kind === "file") ||
    transfer.files?.length
  ));
}

function filesFromTransfer(transfer) {
  if (!transfer) return [];
  const items = Array.from(transfer.items || []);
  if (items.some((item) => item.webkitGetAsEntry?.()?.isDirectory)) {
    showToast("Choose files, or zip the folder before attaching it.");
    return [];
  }
  // These expose the same files in most browsers. Use a fallback, not both,
  // to avoid uploading each pasted or dropped file twice.
  const files = Array.from(transfer.files || []);
  return files.length ? files : items
    .filter((item) => item.kind === "file")
    .map((item) => item.getAsFile())
    .filter(Boolean);
}

async function attachFiles(fileList) {
  try {
    await uploadFiles(fileList);
  } catch (error) {
    showToast(error.message || "Could not attach files. Please try again.");
  }
}

function isChatDropTarget(target) {
  return target instanceof Element &&
    el.projectModal.classList.contains("hidden") &&
    Boolean(target.closest("#messages, .composer-shell, #file-drop-overlay"));
}

function resetFileDrop() {
  el.fileDropOverlay.classList.add("hidden");
}

function autosizeTextarea() {
  el.messageInput.style.height = "auto";
  el.messageInput.style.height =
    `${Math.min(el.messageInput.scrollHeight, 180)}px`;
}

function updateComposerState() {
  const busy = isActiveConversationBusy();
  const uploadCount = activeUploadCount();
  el.sendButton.classList.toggle("stop-mode", busy);
  el.sendButton.textContent = busy ? "■" : "↑";
  el.sendButton.disabled = uploadCount > 0 && !busy;
  el.sendButton.title = busy ? "Stop generation" : uploadCount ? "Uploading files" : "Send";
  el.attachmentStatus.textContent = uploadCount
    ? `Uploading ${uploadCount} file${uploadCount === 1 ? "" : "s"}...`
    : "";
  el.attachmentStatus.classList.toggle("hidden", !uploadCount);
  el.pendingFiles.setAttribute("aria-busy", String(uploadCount > 0));
}

async function stopGeneration() {
  if (!state.activeConversationId || !isActiveConversationBusy()) return;
  const generation = generationForConversation(state.activeConversationId);
  try {
    await api(
      `/api/conversations/${state.activeConversationId}/cancel`,
      { method: "POST" }
    );
    if (generation) {
      generation.status = "cancelling";
      generation.status_label = "Stopping";
      updateGenerationView(generation);
    }
  } catch (error) {
    console.warn("Could not signal backend cancellation", error);
  }
  updateComposerState();
}

function messageRequestPayload(content, attachmentIds) {
  return {
    content,
    model_id: el.model.value,
    reasoning_effort: el.reasoning.value,
    verbosity: el.verbosity.value,
    max_output_tokens: Number(el.maxOutputTokens.value),
    use_code_interpreter: el.codeInterpreter.checked,
    code_interpreter_memory_limit: el.codeMemoryLimit.value,
    fresh_code_interpreter: el.codeInterpreter.checked && el.freshCodeInterpreter.checked,
    use_web_search: el.webSearch.checked,
    research_depth: "thorough",
    web_allowed_domains: parseDomainList(el.webAllowedDomains.value),
    web_blocked_domains: parseDomainList(el.webBlockedDomains.value),
    attachment_ids: attachmentIds,
  };
}

async function sendMessageWithContent(
  content,
  attachmentIds = [],
  { clearComposer = false } = {}
) {
  const cleaned = content.trim();
  if (!cleaned) return;

  const conversationId = await ensureConversation();
  if (isConversationBusy(conversationId)) return;
  if (clearComposer && activeUploadCount()) {
    showToast("Wait for your files to finish uploading before sending.");
    return;
  }

  const pendingBeforeSend = [...state.pendingAttachments];
  state.pendingGenerationConversations.add(conversationId);
  updateComposerState();
  renderConversations();

  followLatest = true;
  updateJumpLatest();
  const optimistic = {
    role: "user",
    content: cleaned,
    metadata: { attachment_ids: attachmentIds },
  };

  if (el.messages.querySelector(".welcome")) el.messages.innerHTML = "";
  const optimisticElement = messageElement(optimistic, true);
  el.messages.appendChild(optimisticElement);
  const streaming = addStreamingAssistant();

  if (clearComposer) {
    setPendingAttachments([]);
    el.messageInput.value = "";
    autosizeTextarea();
  }

  try {
    const started = await api(
      `/api/conversations/${conversationId}/messages/start`,
      {
        method: "POST",
        body: JSON.stringify(messageRequestPayload(cleaned, attachmentIds)),
      }
    );

    const generation = registerGeneration(started.generation);
    el.freshCodeInterpreter.checked = false;
    generation.attachments = pendingBeforeSend.filter((attachment) =>
      attachmentIds.includes(attachment.id)
    );
    optimisticElement.replaceWith(messageElement(started.user_message));
    state.pendingGenerationConversations.delete(conversationId);

    if (
      state.activeConversationId === conversationId &&
      document.body.contains(streaming.row)
    ) {
      generation.view = streaming;
      updateGenerationView(generation);
    } else {
      clearInterval(streaming.timer);
      generation.view = null;
    }

    await loadWorkspace();
    if (ACTIVE_GENERATION_STATUSES.has(generation.status)) {
      await ensureGenerationConnection(generation.id, conversationId);
    } else {
      await finalizeGeneration(generation);
    }
  } catch (error) {
    state.pendingGenerationConversations.delete(conversationId);
    if (document.body.contains(streaming.row)) {
      finishStreamingAssistant(streaming);
    } else {
      clearInterval(streaming.timer);
    }
    optimisticElement.remove();

    if (
      clearComposer &&
      state.activeConversationId === conversationId &&
      !el.messageInput.value.trim()
    ) {
      el.messageInput.value = cleaned;
      setPendingAttachments(pendingBeforeSend);
      autosizeTextarea();
    }
    showToast(error.message);
  } finally {
    updateComposerState();
    el.messageInput.focus();
  }
}

async function sendMessage() {
  if (activeUploadCount()) {
    showToast("Wait for your files to finish uploading before sending.");
    return;
  }
  const content = el.messageInput.value;
  const attachmentIds = state.pendingAttachments.map((item) => item.id);
  await sendMessageWithContent(content, attachmentIds, {
    clearComposer: true,
  });
}

async function copyMessage(content) {
  try {
    await navigator.clipboard.writeText(content);
    showToast("Copied");
  } catch (_) {
    showToast("Could not copy message");
  }
}

function startInlineEdit(row, message) {
  if (isActiveConversationBusy()) return;

  const inner = row.querySelector(".message-inner");
  if (!inner || inner.querySelector(".message-editor")) return;

  const original = inner.innerHTML;
  inner.innerHTML = "";

  const editor = document.createElement("textarea");
  editor.className = "message-editor";
  editor.value = message.content;
  editor.rows = Math.max(3, message.content.split("\n").length);

  const controls = document.createElement("div");
  controls.className = "message-editor-controls";

  const cancel = document.createElement("button");
  cancel.className = "secondary-button";
  cancel.textContent = "Cancel";
  cancel.addEventListener("click", () => {
    inner.innerHTML = original;
    renderMessages(state.activeConversation.messages);
  });

  const submit = document.createElement("button");
  submit.className = "primary-button";
  submit.textContent = "Send";
  submit.addEventListener("click", async () => {
    const next = editor.value.trim();
    if (!next) return;
    const attachmentIds = message.metadata?.attachment_ids || [];
    await api(
      `/api/conversations/${state.activeConversationId}/messages/${message.id}`,
      { method: "DELETE" }
    );
    await refreshActiveConversation();
    await sendMessageWithContent(next, attachmentIds);
  });

  controls.append(cancel, submit);
  inner.append(editor, controls);
  editor.focus();
  editor.setSelectionRange(editor.value.length, editor.value.length);
}

async function regenerateMessage(message) {
  if (isActiveConversationBusy() || !state.activeConversation) return;

  const messages = state.activeConversation.messages;
  const assistantIndex = messages.findIndex((item) => item.id === message.id);
  let userMessage = null;

  for (let index = assistantIndex - 1; index >= 0; index -= 1) {
    if (messages[index].role === "user") {
      userMessage = messages[index];
      break;
    }
  }

  if (!userMessage) {
    showToast("No user message was found to regenerate");
    return;
  }

  const attachmentIds = userMessage.metadata?.attachment_ids || [];
  await api(
    `/api/conversations/${state.activeConversationId}/messages/${userMessage.id}`,
    { method: "DELETE" }
  );
  await refreshActiveConversation();
  await sendMessageWithContent(userMessage.content, attachmentIds);
}

async function branchFromMessage(message) {
  if (isActiveConversationBusy()) return;

  const branch = await api(
    `/api/conversations/${state.activeConversationId}/branch/${message.id}`,
    { method: "POST" }
  );

  if (branch.project_id) {
    state.activeProjectFilter = branch.project_id;
  } else {
    state.activeProjectFilter = "general";
  }

  await loadWorkspace();
  await openConversation(branch.id);
  showToast("Conversation branched");
}

async function deleteFromMessage(message) {
  if (isActiveConversationBusy()) return;
  if (!confirm("Delete this message and everything after it?")) return;

  await api(
    `/api/conversations/${state.activeConversationId}/messages/${message.id}`,
    { method: "DELETE" }
  );
  await refreshActiveConversation();
  await loadWorkspace();
}

async function moveConversation(conversation) {
  const choices = [
    "0: General",
    ...state.projects.map(
      (project, index) => `${index + 1}: ${project.name}`
    ),
  ].join("\n");

  const answer = prompt(`Move chat to:\n\n${choices}`, "0");
  if (answer === null) return;

  const number = Number(answer);
  if (!Number.isInteger(number) || number < 0 || number > state.projects.length) {
    showToast("Invalid project selection");
    return;
  }

  const projectId = number === 0 ? null : state.projects[number - 1].id;
  await api(`/api/conversations/${conversation.id}`, {
    method: "PATCH",
    body: JSON.stringify({ project_id: projectId }),
  });

  await loadWorkspace();
  if (state.activeConversationId === conversation.id) {
    await refreshActiveConversation();
  }
}

function refreshProjectModelSelect(selectedModel) {
  const fallback = state.catalog.models.some(
    (model) => model.id === selectedModel
  )
    ? selectedModel
    : state.catalog.default_model;

  fillSelect(
    el.projectModel,
    state.catalog.models,
    fallback,
    (model) => model.label
  );
}

async function createProject() {
  const project = await api("/api/projects", {
    method: "POST",
    body: JSON.stringify({
      name: "New project",
      instructions: "",
      default_model_id: el.model.value || state.catalog.default_model,
    }),
  });

  state.activeProjectFilter = project.id;
  await loadWorkspace();
  await openProjectModal(project.id);
}

async function openProjectModal(projectId) {
  const project = await api(`/api/projects/${projectId}`);
  state.editingProjectId = projectId;

  el.projectModalTitle.textContent = project.name;
  el.projectName.value = project.name;
  el.projectInstructions.value = project.instructions || "";

  refreshProjectModelSelect(project.default_model_id);

  renderProjectFiles(project);
  el.projectModal.classList.remove("hidden");
  el.projectName.focus();
}

function closeProjectModal() {
  state.editingProjectId = null;
  el.projectModal.classList.add("hidden");
  el.projectFileInput.value = "";
}

function renderProjectFiles(project) {
  el.projectFilesList.innerHTML = "";

  if (!project.files.length) {
    const empty = document.createElement("div");
    empty.className = "project-files-empty";
    empty.textContent = "No project files yet.";
    el.projectFilesList.appendChild(empty);
    return;
  }

  project.files.forEach((file) => {
    const row = document.createElement("div");
    row.className = "project-file-row";

    const active = document.createElement("input");
    active.type = "checkbox";
    active.checked = file.is_active;
    active.title = "Use this file in project chats";
    active.addEventListener("change", async () => {
      await api(
        `/api/projects/${project.id}/files/${file.id}`,
        {
          method: "PATCH",
          body: JSON.stringify({ is_active: active.checked }),
        }
      );
      await loadProjects();
    });

    const info = document.createElement("div");
    info.className = "project-file-info";

    const name = document.createElement("a");
    name.className = "project-file-name";
    name.textContent = file.original_name;
    name.href = `/api/projects/${project.id}/files/${file.id}/download`;

    const size = document.createElement("span");
    size.className = "project-file-size";
    size.textContent = formatBytes(file.size_bytes);

    info.append(name, size);

    const remove = document.createElement("button");
    remove.className = "mini-button";
    remove.title = "Delete project file";
    remove.textContent = "×";
    remove.addEventListener("click", async () => {
      if (!confirm(`Delete "${file.original_name}" from this project?`)) return;
      await api(
        `/api/projects/${project.id}/files/${file.id}`,
        { method: "DELETE" }
      );
      await openProjectModal(project.id);
      await loadProjects();
    });

    row.append(active, info, remove);
    el.projectFilesList.appendChild(row);
  });
}

function formatBytes(bytes) {
  const value = Number(bytes);
  if (!Number.isFinite(value)) return "";
  if (value < 1024) return `${value} B`;
  if (value < 1024 * 1024) return `${(value / 1024).toFixed(1)} KB`;
  return `${(value / (1024 * 1024)).toFixed(1)} MB`;
}

async function saveProject() {
  if (!state.editingProjectId) return;

  const projectId = state.editingProjectId;
  const name = el.projectName.value.trim();
  if (!name) {
    showToast("Project name is required");
    return;
  }

  await api(`/api/projects/${projectId}`, {
    method: "PATCH",
    body: JSON.stringify({
      name,
      instructions: el.projectInstructions.value,
      default_model_id: el.projectModel.value,
    }),
  });

  closeProjectModal();
  await loadWorkspace();
  if (state.activeConversation?.project_id === projectId) {
    await refreshActiveConversation();
  }
  showToast("Project saved");
}

async function deleteProject() {
  if (!state.editingProjectId) return;

  const projectId = state.editingProjectId;
  const name = el.projectName.value || "this project";
  if (!confirm(`Delete "${name}"? Its chats will be kept under General.`)) {
    return;
  }

  await api(`/api/projects/${projectId}`, { method: "DELETE" });
  closeProjectModal();

  if (state.activeProjectFilter === projectId) {
    state.activeProjectFilter = "general";
  }

  await loadWorkspace();
  if (state.activeConversationId) {
    await refreshActiveConversation();
  }
  showToast("Project deleted. Its chats were moved to General.");
}

async function uploadProjectFiles(fileList) {
  if (!state.editingProjectId || !fileList.length) return;

  const form = new FormData();
  Array.from(fileList).forEach((file) => form.append("files", file));

  showToast("Uploading project files...");
  await api(
    `/api/projects/${state.editingProjectId}/files`,
    { method: "POST", body: form }
  );

  await openProjectModal(state.editingProjectId);
  await loadProjects();
  showToast("Project files added");
}

async function initialize() {
  const request = openConversationRequest;
  try {
    state.catalog = await api("/api/catalog");
    document.title = state.catalog.title;

    refreshModelSelect(state.catalog.default_model);

    await loadWorkspace();

    if (request !== openConversationRequest) return;
    if (state.conversations.length) {
      await openConversation(state.conversations[0].id);
    } else {
      renderEmpty();
    }
  } catch (error) {
    showToast(error.message);
  }
}

let statusRefreshInFlight = false;

function fileCaptureActive(capture) {
  return ["pending", "saving", "retrying"].includes(capture?.status);
}

function fileCaptureLabel(capture) {
  const saved = capture.saved_count || 0;
  const requested = capture.requested_count || 0;
  const unresolved = capture.unresolved_count || 0;
  const pending = capture.pending_count || 0;
  let label = `${saved} files saved locally.`;
  if (requested) label += ` ${capture.saved_requested_count || 0} of ${requested} linked downloads saved.`;
  if (capture.status === 'unavailable') {
    return `${label} Automatic checking stopped. Open File status or click a missing link to retry retrieval.`;
  }
  if (capture.current_bytes > 0) {
    label += ` ${(capture.current_bytes / 1048576).toFixed(1)} MB received`;
    if (capture.current_size > 0) label += ` of ${(capture.current_size / 1048576).toFixed(1)} MB`;
    return `${label} for the current file. Downloads update automatically.`;
  }
  if (capture.status === 'retrying') {
    label += unresolved ? ` Waiting for ${unresolved} missing linked download${unresolved === 1 ? '' : 's'}.`
      : pending ? ` Waiting to retry ${pending} file download${pending === 1 ? '' : 's'}.` : ' Waiting for provider file records.';
    if (capture.next_retry_at) label += ` Next check in ${Math.max(0, Math.ceil(capture.next_retry_at - Date.now() / 1000))} seconds.`;
  } else {
    label += unresolved ? ` Checking ${unresolved} missing linked download${unresolved === 1 ? '' : 's'}.`
      : ' Checking provider files.';
  }
  return `${label} Downloads update automatically; the chat does not need to stay open.`;
}

function fileStatusElement(message, conversationId) {
  const details = document.createElement('details');
  details.className = 'file-status workspace-files';
  const summary = document.createElement('summary');
  summary.textContent = 'File status';
  details.appendChild(summary);
  const body = document.createElement('div');
  details.appendChild(body);
  const refresh = document.createElement('button');
  refresh.type = 'button';
  refresh.className = 'message-action';
  refresh.textContent = 'Refresh file status';
  details.appendChild(refresh);
  const load = async () => {
    if (refresh.disabled) return;
    refresh.disabled = true;
    body.textContent = 'Checking saved file records...';
    try {
      const result = await api(`/api/conversations/${conversationId}/messages/${message.id}/files/status`);
      body.replaceChildren();
      const overview = document.createElement('p');
      overview.textContent = `${result.local_file_count} files from this response are saved locally. ${result.saved_requested_count} of ${result.requested_count} linked downloads have an exact local match.`;
      body.appendChild(overview);
      for (const file of result.linked_files) {
        const item = document.createElement('div');
        item.className = 'file-status-item';
        const path = document.createElement('code');
        path.textContent = file.sandbox_path;
        item.appendChild(path);
        const description = document.createElement('p');
        description.textContent = {
          saved: 'Saved locally.',
          ambiguous: 'More than one saved file matches this path. Inspect the versions below.',
          download_pending: 'The provider supplied a file ID, but a local copy is not available yet.',
          verified_unpublished: 'Code Interpreter verified this file. You can retry saving it locally.',
          unmatched: 'No saved file or provider file ID matches this link. This does not establish whether the file existed in the sandbox.',
        }[file.status] || 'Status unavailable.';
        if (file.http_status) description.textContent += ` Provider HTTP status: ${file.http_status}.`;
        item.appendChild(description);
        const addDownload = (download, candidate) => {
          const link = document.createElement('a');
          link.className = 'generated-file';
          link.href = download.url;
          link.download = download.filename;
          link.textContent = candidate
            ? `${download.sandbox_path || download.filename} (${download.scope === 'earlier_response' ? 'earlier response' : 'this response'}, ${(download.size_bytes / 1048576).toFixed(2)} MB)`
            : `Download ${download.filename}`;
          item.appendChild(link);
        };
        if (file.download) {
          addDownload(file.download, false);
        } else {
          const messageLinks = details.closest('.message-row')?.querySelectorAll('a[data-sandbox-path]') || [];
          if ([...messageLinks].some(link => link.dataset.sandboxPath === file.sandbox_path)) {
            const retry = document.createElement('a');
            retry.className = 'message-action';
            retry.href = '#';
            retry.dataset.sandboxPath = file.sandbox_path;
            retry.textContent = 'Retry download';
            item.appendChild(retry);
          }
        }
        if (file.candidates.length) {
          const note = document.createElement('p');
          note.textContent = 'Saved candidates with this filename. These have not been substituted for the requested file:';
          item.appendChild(note);
          file.candidates.forEach(candidate => addDownload(candidate, true));
        }
        body.appendChild(item);
      }
    } catch (error) {
      body.textContent = error.message;
    } finally {
      refresh.disabled = false;
    }
  };
  refresh.addEventListener('click', load);
  details.addEventListener('toggle', () => { if (details.open && !body.childNodes.length) load(); });
  return details;
}

async function refreshFileSaves() {
  const conversation = state.activeConversation;
  if (!conversation) return;
  for (const message of conversation.messages || []) {
    if (!fileCaptureActive(message.metadata?.file_capture)) continue;
    const metadata = await api(`/api/conversations/${conversation.id}/messages/${message.id}/files`);
    if (state.activeConversation !== conversation) return;
    const row = [...el.messages.querySelectorAll(".message-row")].find(item => item.dataset.messageId === message.id);
    const selection = document.getSelection();
    if (!row || row.querySelector("[data-recovering], textarea") ||
        (selection && !selection.isCollapsed && row.contains(selection.anchorNode))) continue;
    const changed = ["generated_files", "workspace_sources", "file_errors"].some(
      key => JSON.stringify(metadata[key] || []) !== JSON.stringify(message.metadata[key] || []));
    Object.assign(message.metadata, metadata);
    if (!changed && fileCaptureActive(metadata.file_capture)) {
      const progress = row.querySelector(".file-capture-progress");
      if (progress) progress.textContent = fileCaptureLabel(metadata.file_capture);
      continue;
    }
    const top = el.messages.scrollTop;
    const above = row.getBoundingClientRect().bottom <= el.messages.getBoundingClientRect().top;
    const height = row.offsetHeight;
    const opened = [...row.querySelectorAll("details")].map(details => details.open);
    const replacement = messageElement(message);
    replacement.querySelectorAll("details").forEach((details, index) => { details.open = opened[index] || false; });
    const inspection = row.querySelector('.file-status');
    if (inspection && !changed) replacement.querySelector('.file-status')?.replaceWith(inspection);
    clearMathTypeset(row);
    row.replaceWith(replacement);
    el.messages.scrollTop = followLatest ? el.messages.scrollHeight : top + (above ? replacement.offsetHeight - height : 0);
  }
}

async function refreshConversationStatuses() {
  if (document.hidden || !state.catalog || statusRefreshInFlight) return;
  statusRefreshInFlight = true;
  try {
    await loadConversations();
    await refreshFileSaves();
    for (const generation of state.generations.values()) {
      if (!ACTIVE_GENERATION_STATUSES.has(generation.status) && !generation.finalized && !generation.finalizing) {
        await finalizeGeneration(generation);
      }
    }
    const activeSummary = state.conversations.find(
      (item) => item.id === state.activeConversationId
    );
    if (activeSummary?.unread && !isActiveConversationBusy()) {
      await openConversation(activeSummary.id, {
        clearPending: false,
        markRead: true,
      });
    }
  } catch (error) {
    console.debug("Conversation status refresh skipped", error);
  } finally {
    statusRefreshInFlight = false;
  }
}

el.newChat.addEventListener("click", createConversation);
el.addProject.addEventListener("click", createProject);
el.allChatsFilter.addEventListener("click", () => selectProjectFilter("all"));
el.generalChatsFilter.addEventListener("click", () =>
  selectProjectFilter("general")
);

el.model.addEventListener("change", refreshModelControls);

el.settingsToggle.addEventListener("click", () => {
  el.settingsPanel.classList.toggle("hidden");
});
el.webSearch.addEventListener("change", updateToolControls);
el.codeInterpreter.addEventListener("change", updateToolControls);

el.sidebarToggle.addEventListener("click", () => {
  el.sidebar.classList.toggle("open");
});

el.fileInput.addEventListener("change", async () => {
  const files = Array.from(el.fileInput.files || []);
  el.fileInput.value = "";
  await attachFiles(files);
});

el.messageInput.addEventListener("paste", (event) => {
  const files = filesFromTransfer(event.clipboardData);
  if (!files.length) return; // Let the browser handle ordinary text paste.
  event.preventDefault();
  void attachFiles(files);
});

for (const eventName of ["dragenter", "dragover"]) {
  document.addEventListener(eventName, (event) => {
    if (!transferHasFiles(event.dataTransfer)) return;
    // Prevent files dropped elsewhere on the page from navigating away.
    event.preventDefault();
    const accepted = isChatDropTarget(event.target);
    event.dataTransfer.dropEffect = accepted ? "copy" : "none";
    el.fileDropOverlay.classList.toggle("hidden", !accepted);
  });
}

document.addEventListener("dragleave", (event) => {
  if (!isChatDropTarget(event.relatedTarget)) resetFileDrop();
});
document.addEventListener("dragend", resetFileDrop);
window.addEventListener("blur", resetFileDrop);
document.addEventListener("keydown", (event) => {
  if (event.key === "Escape") resetFileDrop();
});
document.addEventListener("drop", (event) => {
  resetFileDrop();
  if (!transferHasFiles(event.dataTransfer)) return;
  event.preventDefault();
  if (!isChatDropTarget(event.target)) return;
  const files = filesFromTransfer(event.dataTransfer);
  if (files.length) {
    el.messageInput.focus();
    void attachFiles(files);
  }
});

el.sendButton.addEventListener("click", () => {
  if (isActiveConversationBusy()) {
    stopGeneration();
  } else {
    sendMessage();
  }
});

el.messageInput.addEventListener("input", autosizeTextarea);
el.messageInput.addEventListener("keydown", (event) => {
  if (event.key === "Enter" && !event.shiftKey) {
    event.preventDefault();
    if (!isActiveConversationBusy()) sendMessage();
  }
});

el.projectModalClose.addEventListener("click", closeProjectModal);
el.cancelProject.addEventListener("click", closeProjectModal);
el.saveProject.addEventListener("click", saveProject);
el.deleteProject.addEventListener("click", deleteProject);
el.projectFileInput.addEventListener("change", async () => {
  try {
    await uploadProjectFiles(el.projectFileInput.files);
  } catch (error) {
    showToast(error.message);
  } finally {
    el.projectFileInput.value = "";
  }
});
el.projectModal.addEventListener("click", (event) => {
  if (event.target === el.projectModal) closeProjectModal();
});

initialize().then(() => {
  setInterval(refreshConversationStatuses, 2500);
});

document.addEventListener("visibilitychange", () => {
  if (!document.hidden) refreshConversationStatuses();
});
