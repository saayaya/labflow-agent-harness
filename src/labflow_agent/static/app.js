/* LabFlow Agent Harness Web Console
 * 安全铁律：全文件严格零 innerHTML / outerHTML / insertAdjacentHTML / eval，
 * 所有文本与 Markdown 均经由 document.createElement + textContent 安全构造。
 */
(() => {
  "use strict";

  const TOOL_RISK_MAP = {
    list_tasks: "READ",
    search_knowledge: "READ",
    load_skill: "READ",
    create_task: "WRITE",
    update_task_status: "WRITE",
    compile_wiki_page: "WRITE",
    delete_task: "DANGEROUS",
  };

  const state = {
    activeRunId: null,
    lastSeq: 0,
    eventSource: null,
    sseRetries: 0,
    reconnectTimer: null,
    isSubmitting: false,
    requestEpoch: 0,
    mcpConfigText: "",
  };

  const els = {
    pillLlm: document.getElementById("pill-llm"),
    pillLabflow: document.getElementById("pill-labflow"),
    pillTokens: document.getElementById("pill-tokens"),
    historySelect: document.getElementById("run-history-select"),
    chatFeed: document.getElementById("chat-feed"),
    promptForm: document.getElementById("prompt-form"),
    promptInput: document.getElementById("prompt-input"),
    sendBtn: document.getElementById("send-btn"),
    runStateIndicator: document.getElementById("run-state-indicator"),
    telemetryTime: document.getElementById("telemetry-time"),
    telemetryStep: document.getElementById("telemetry-step"),
    telemetryBudget: document.getElementById("telemetry-budget"),
    telemetrySkills: document.getElementById("telemetry-skills"),
    telemetryNonce: document.getElementById("telemetry-nonce"),
    traceList: document.getElementById("trace-list"),
    skillsSavedBadge: document.getElementById("skills-saved-badge"),
    skillsTokenCaption: document.getElementById("skills-token-caption"),
    skillsTokenProgress: document.getElementById("skills-token-progress"),
    skillsCatalog: document.getElementById("skills-catalog"),
    skillPreview: document.getElementById("skill-preview"),
    wikiSearchForm: document.getElementById("wiki-search-form"),
    wikiSearchInput: document.getElementById("wiki-search-input"),
    wikiResetBtn: document.getElementById("wiki-reset-btn"),
    wikiList: document.getElementById("wiki-list"),
    wikiDetail: document.getElementById("wiki-detail"),
    mcpPendingBox: document.getElementById("mcp-pending-box"),
    auditList: document.getElementById("audit-list"),
    refreshAuditBtn: document.getElementById("refresh-audit-btn"),
    mcpConfigPre: document.getElementById("mcp-config-pre"),
    copyMcpBtn: document.getElementById("copy-mcp-btn"),
    openApiSettingsBtn: document.getElementById("open-api-settings-btn"),
    settingsDialog: document.getElementById("llm-settings-dialog"),
    settingsForm: document.getElementById("llm-settings-form"),
    cfgPresetBar: document.getElementById("cfg-preset-bar"),
    cfgMode: document.getElementById("cfg-llm-mode"),
    cfgModel: document.getElementById("cfg-llm-model"),
    cfgBaseUrl: document.getElementById("cfg-llm-base-url"),
    cfgApiKey: document.getElementById("cfg-llm-api-key"),
    cfgToggleKeyBtn: document.getElementById("cfg-toggle-key-btn"),
    cfgKeyStatus: document.getElementById("cfg-key-status"),
    cfgClearKeyRow: document.getElementById("cfg-clear-key-row"),
    cfgClearKey: document.getElementById("cfg-clear-key"),
    cfgPersistEnv: document.getElementById("cfg-persist-env"),
    cfgFeedback: document.getElementById("cfg-feedback"),
    cfgTestBtn: document.getElementById("cfg-test-btn"),
    cfgSaveBtn: document.getElementById("cfg-save-btn"),
    cfgCancelBtn: document.getElementById("cfg-cancel-btn"),
    cfgCloseBtn: document.getElementById("cfg-close-btn"),
  };

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined && text !== null) node.textContent = String(text);
    return node;
  }

  function clearNode(node) {
    while (node.firstChild) {
      node.removeChild(node.firstChild);
    }
  }

  // 仅在普通服务登录时换取短时 HttpOnly Cookie。操作者凭据按次输入，不落盘。
  const access = document.getElementById("access-dialog");
  const accessForm = document.getElementById("access-form");
  const accessInput = document.getElementById("access-secret");
  const accessError = document.getElementById("access-error");
  const sessionButton = document.getElementById("session-btn");
  let loginPending = null;
  let signedIn = false;
  document.getElementById("access-cancel").addEventListener("click", () => access.close());

  function askForKey(operator) {
    if (access.open) throw new Error("请先完成当前验证");
    document.getElementById("access-title").textContent = operator ? "人工确认" : "登录控制台";
    document.getElementById("access-label").textContent = operator ? "操作者凭据" : "服务密钥";
    document.getElementById("access-help").textContent = operator
      ? "输入 HARNESS_OPERATOR_KEY。未配置时，请查看服务端 data/operator.key。仅用于本次操作。"
      : "输入 HARNESS_API_KEY，建立 30 分钟同源会话。请勿填写大模型 API Key。";
    accessError.classList.add("is-hidden");
    accessInput.value = "";
    return new Promise((resolve, reject) => {
      let submitted = false;
      accessForm.onsubmit = async (event) => {
        event.preventDefault();
        const secret = accessInput.value;
        accessInput.value = "";
        if (submitted) return;
        submitted = true;
        try {
          if (!operator) {
            const res = await fetch("/api/v1/session", {
              method: "POST", headers: { "X-API-Key": secret },
            });
            if (!res.ok) throw new Error("登录失败，请检查服务密钥。");
            signedIn = true;
            sessionButton.textContent = "退出登录";
          }
          access.close();
          resolve(operator ? secret : null);
        } catch (error) {
          submitted = false;
          accessError.textContent = error.message;
          accessError.classList.remove("is-hidden");
          accessInput.focus();
        }
      };
      access.addEventListener("close", () => {
        accessInput.value = "";
        accessForm.onsubmit = null;
        if (!submitted) reject(new Error("已取消验证"));
      }, { once: true });
      access.showModal();
    });
  }

  async function login() {
    signedIn = false;
    sessionButton.classList.remove("is-hidden");
    sessionButton.textContent = "登录控制台";
    if (!loginPending) loginPending = askForKey(false).finally(() => { loginPending = null; });
    return loginPending;
  }

  sessionButton.addEventListener("click", async () => {
    if (signedIn) {
      await fetch("/api/v1/session", { method: "DELETE" });
      location.reload();
      return;
    }
    try { await login(); loadPanels(); } catch { /* 用户取消 */ }
  });

  async function apiFetch(url, options = {}) {
    const opts = {
      method: options.method || "GET",
      headers: { Accept: "application/json", ...(options.headers || {}) },
    };
    if (options.body !== undefined) {
      opts.headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(options.body);
    }
    if (opts.method === "POST" &&
        (url === "/api/v1/wiki/sync" || /^\/api\/v1\/llm-config/.test(url) || /\/(approve|reject|issue-token)$/.test(url))) {
      opts.headers["X-Operator-Key"] = await askForKey(true);
    }
    async function send() {
      let response = await fetch(url, opts);
      if (response.status === 401) {
        await login();
        response = await fetch(url, opts);
      }
      return response;
    }
    let res = await send();
    if (res.status === 403 && !opts.headers["X-Operator-Key"] &&
        (await res.clone().json().catch(() => null))?.error?.code === "OPERATOR_REQUIRED") {
      opts.headers["X-Operator-Key"] = await askForKey(true);
      res = await send();
    }
    const data = await res.json().catch(() => ({ ok: false, error: { message: "响应解析失败" } }));
    if (!res.ok || data.ok === false) {
      const msg = (data && data.error && data.error.message) || `HTTP ${res.status}`;
      throw new Error(msg);
    }
    return data.data;
  }

  // 安全行内 Markdown 渲染（支持嵌套 `code` 于 **bold** 中、严格 https?:// 链接白名单）
  function appendInlineMarkdown(parent, line) {
    const tokenRe = /(\*\*[^*]+\*\*|`[^`]+`|\[[^\]]+\]\((https?:\/\/[^\s)]+)\))/g;
    let lastIndex = 0;
    let match;
    while ((match = tokenRe.exec(line)) !== null) {
      if (match.index > lastIndex) {
        parent.appendChild(document.createTextNode(line.slice(lastIndex, match.index)));
      }
      const token = match[0];
      if (token.startsWith("**") && token.endsWith("**")) {
        const strong = el("strong");
        const inner = token.slice(2, -2);
        if (inner.includes("`") || inner.includes("[")) {
          appendInlineMarkdown(strong, inner);
        } else {
          strong.textContent = inner;
        }
        parent.appendChild(strong);
      } else if (token.startsWith("`") && token.endsWith("`")) {
        parent.appendChild(el("code", "md-inline-code", token.slice(1, -1)));
      } else if (token.startsWith("[")) {
        const labelEnd = token.indexOf("](");
        const label = token.slice(1, labelEnd);
        const href = match[2] || "";
        if (/^https?:\/\//i.test(href)) {
          const link = el("a", "md-link");
          link.href = href;
          link.target = "_blank";
          link.rel = "noopener noreferrer";
          appendInlineMarkdown(link, label);
          parent.appendChild(link);
        } else {
          parent.appendChild(document.createTextNode(label));
        }
      }
      lastIndex = tokenRe.lastIndex;
    }
    if (lastIndex < line.length) {
      parent.appendChild(document.createTextNode(line.slice(lastIndex)));
    }
  }

  // 安全块级 Markdown 渲染（零 innerHTML，支持标题、无序/有序列表、合并引用/冲突警报块、代码块、语义表格）
  function renderSafeMarkdown(text) {
    const container = el("div", "md-body");
    const lines = String(text || "").split(/\r?\n/);
    let listEl = null;
    let listType = null;
    let quoteLines = [];
    let tableRows = [];
    let inCode = false;
    let codeBuf = [];

    function flushList() {
      if (listEl) {
        container.appendChild(listEl);
        listEl = null;
        listType = null;
      }
    }

    function flushQuote() {
      if (quoteLines.length === 0) return;
      const isWarn = quoteLines[0].startsWith("[!WARNING]");
      const bq = el("blockquote", isWarn ? "md-callout-warn" : "");
      let innerUl = null;
      const flushInnerUl = () => {
        if (innerUl) {
          bq.appendChild(innerUl);
          innerUl = null;
        }
      };
      quoteLines.forEach((ql, idx) => {
        if (idx === 0 && isWarn) {
          const titleText = ql.replace(/^\[!WARNING\]\s*/, "").trim() || "警告";
          bq.appendChild(el("p", "md-callout-title", `⚠️ ${titleText}`));
          return;
        }
        if (!ql) {
          flushInnerUl();
          return;
        }
        if (ql.startsWith("- ") || ql.startsWith("* ")) {
          if (!innerUl) innerUl = el("ul");
          const li = el("li");
          appendInlineMarkdown(li, ql.slice(2));
          innerUl.appendChild(li);
        } else {
          flushInnerUl();
          const p = el("p");
          appendInlineMarkdown(p, ql);
          bq.appendChild(p);
        }
      });
      flushInnerUl();
      container.appendChild(bq);
      quoteLines = [];
    }

    function flushTable() {
      if (tableRows.length === 0) return;
      const wrap = el("div", "md-table-wrap");
      wrap.tabIndex = 0;
      wrap.setAttribute("role", "region");
      wrap.setAttribute("aria-label", "结构化数据表格");
      const table = el("table", "md-table");
      const filtered = tableRows.filter(
        (row) => !/^\|?\s*:?-{2,}:?\s*(\|\s*:?-{2,}:?\s*)+\|?$/.test(row)
      );
      if (filtered.length > 0) {
        const thead = el("thead");
        const tbody = el("tbody");
        filtered.forEach((rawRow, rowIdx) => {
          const cells = rawRow
            .replace(/^\|/, "")
            .replace(/\|$/, "")
            .split("|")
            .map((c) => c.trim());
          const tr = el("tr");
          const cellTag = rowIdx === 0 ? "th" : "td";
          for (const cellText of cells) {
            const cell = el(cellTag);
            if (cellTag === "th") cell.scope = "col";
            appendInlineMarkdown(cell, cellText);
            tr.appendChild(cell);
          }
          if (rowIdx === 0) {
            thead.appendChild(tr);
          } else {
            tbody.appendChild(tr);
          }
        });
        table.appendChild(thead);
        if (tbody.childNodes.length > 0) {
          table.appendChild(tbody);
        }
      }
      wrap.appendChild(table);
      container.appendChild(wrap);
      tableRows = [];
    }

    function flushAll() {
      flushList();
      flushQuote();
      flushTable();
    }

    for (const rawLine of lines) {
      if (rawLine.trim().startsWith("```")) {
        flushAll();
        if (!inCode) {
          inCode = true;
          codeBuf = [];
        } else {
          container.appendChild(el("pre", "code-block", codeBuf.join("\n")));
          inCode = false;
          codeBuf = [];
        }
        continue;
      }
      if (inCode) {
        codeBuf.push(rawLine);
        continue;
      }

      const trimmed = rawLine.trim();
      if (!trimmed) {
        flushAll();
        continue;
      }
      if (trimmed === ">" || trimmed.startsWith("> ")) {
        flushList();
        flushTable();
        quoteLines.push(trimmed === ">" ? "" : trimmed.slice(2).trim());
        continue;
      }
      flushQuote();

      if (trimmed.startsWith("|") && trimmed.endsWith("|") && trimmed.split("|").length >= 3) {
        flushList();
        tableRows.push(trimmed);
        continue;
      }
      flushTable();

      if (/^[-*_]{3,}$/.test(trimmed)) {
        flushList();
        container.appendChild(el("hr", "md-hr"));
      } else if (trimmed.startsWith("#### ")) {
        flushList();
        const h4 = el("h4");
        appendInlineMarkdown(h4, trimmed.slice(5));
        container.appendChild(h4);
      } else if (trimmed.startsWith("### ")) {
        flushList();
        const h3 = el("h3");
        appendInlineMarkdown(h3, trimmed.slice(4));
        container.appendChild(h3);
      } else if (trimmed.startsWith("## ") || trimmed.startsWith("# ")) {
        flushList();
        const h2 = el("h2");
        appendInlineMarkdown(h2, trimmed.replace(/^#+\s+/, ""));
        container.appendChild(h2);
      } else if (trimmed.startsWith("- ") || trimmed.startsWith("* ")) {
        if (listType !== "ul") {
          flushList();
          listEl = el("ul");
          listType = "ul";
        }
        const li = el("li");
        appendInlineMarkdown(li, trimmed.slice(2));
        listEl.appendChild(li);
      } else if (/^\d+\.\s+/.test(trimmed)) {
        if (listType !== "ol") {
          flushList();
          listEl = el("ol");
          listType = "ol";
        }
        const li = el("li");
        appendInlineMarkdown(li, trimmed.replace(/^\d+\.\s+/, ""));
        listEl.appendChild(li);
      } else {
        flushList();
        const p = el("p");
        appendInlineMarkdown(p, trimmed);
        container.appendChild(p);
      }
    }
    flushAll();
    if (inCode && codeBuf.length > 0) {
      container.appendChild(el("pre", "code-block", codeBuf.join("\n")));
    }
    return container;
  }

  function riskBadgeClass(level) {
    if (level === "DANGEROUS") return "badge badge-dangerous";
    if (level === "WRITE") return "badge badge-write";
    return "badge badge-read";
  }

  function updateStatusBar(bar, nonce) {
    if (nonce) {
      els.telemetryNonce.textContent = nonce;
    }
    if (!bar) return;
    els.telemetryStep.textContent = `${bar.step} / ${bar.max_steps}`;
    els.telemetryBudget.textContent = String(bar.remaining_budget);
    const skills = Array.isArray(bar.loaded_skills) && bar.loaded_skills.length > 0
      ? bar.loaded_skills.join(", ")
      : "未加载（仅 L1）";
    els.telemetrySkills.textContent = skills;
    els.telemetrySkills.title = skills;
    els.telemetryTime.textContent = bar.now_beijing || "";
  }

  function appendChatCard(role, title, content, isMarkdown = false) {
    const card = el("article", `msg-card ${role === "user" ? "msg-user" : "msg-assistant"}`);
    const meta = el("div", "msg-meta");
    meta.appendChild(el("span", "", title));
    meta.appendChild(el("span", "mono-muted", new Date().toLocaleTimeString("zh-CN")));
    card.appendChild(meta);
    if (isMarkdown) {
      card.appendChild(renderSafeMarkdown(content));
    } else {
      card.appendChild(el("p", "", content));
    }
    els.chatFeed.appendChild(card);
    els.chatFeed.scrollTop = els.chatFeed.scrollHeight;
    return card;
  }

  function appendSecurityAlert(payload) {
    const card = el("div", "alert-card");
    card.setAttribute("role", "alert");
    card.appendChild(
      el("h3", "alert-title", `安全护栏告警：${payload.alert || "PROMPT_INJECTION_SUSPECTED"}`)
    );
    const patterns = Array.isArray(payload.patterns) ? payload.patterns.join(", ") : "";
    card.appendChild(
      el(
        "p",
        "alert-desc",
        `${payload.message || "检测到疑似间接提示注入载荷"}（命中规则：${patterns}；来源工具：${payload.tool_name || "-"}）`
      )
    );
    els.chatFeed.appendChild(card);
    els.chatFeed.scrollTop = els.chatFeed.scrollHeight;
  }

  function markHitlCardDecided(approvalId, noteText) {
    const card = document.getElementById(`hitl-${approvalId}`);
    if (!card) return;
    const actions = card.querySelector(".hitl-actions");
    if (!actions) return;
    clearNode(actions);
    actions.appendChild(el("span", "hitl-decided-note", noteText));
  }

  function appendHitlCard(runId, approval, alreadyDecidedStatus = null) {
    const existing = document.getElementById(`hitl-${approval.id}`);
    if (existing) return;

    const card = el("section", "hitl-card");
    card.id = `hitl-${approval.id}`;
    card.setAttribute("role", "region");
    card.setAttribute("aria-label", "高危操作人工审批卡片");

    const srAnnounce = el("span", "sr-only", `检测到高危操作 ${approval.tool_name}，等待人工审批`);
    srAnnounce.setAttribute("role", "alert");
    card.appendChild(srAnnounce);

    const header = el("div", "hitl-header");
    header.appendChild(el("h3", "hitl-title", "HITL 高危操作硬拦截 — 等待人工审批"));
    header.appendChild(el("span", "badge badge-dangerous", `DANGEROUS · ${approval.tool_name}`));
    card.appendChild(header);

    const preview = approval.preview || {};
    const dl = el("dl", "hitl-kv");
    const pairs = [
      ["审批单 ID", approval.id],
      ["目标任务", `#${preview.task_id ?? approval.args?.task_id ?? "-"} ${preview.title || ""}`],
      ["课题组 / 创建人", `${preview.team_code || "-"} / ${preview.creator_name || "-"}`],
      ["申请原因", preview.reason || approval.args?.reason || "未提供"],
      ["数据源与身份指纹", [preview.mode, preview.binding?.scope?.slice(0, 12)].join(" · ")],
      ["目标版本", preview.binding?.updated_at || "未确认"],
      ["风险说明", preview.warning || "不可逆删除操作，必须由人类确认。"],
      ["过期时间", String(approval.expires_at || "").slice(0, 19)],
    ];
    for (const [k, v] of pairs) {
      dl.appendChild(el("dt", "", k));
      dl.appendChild(el("dd", "", v));
    }
    card.appendChild(dl);

    const actions = el("div", "hitl-actions");
    const statusFinal = alreadyDecidedStatus || (approval.status !== "PENDING" ? approval.status : null);

    if (statusFinal) {
      actions.appendChild(el("span", "hitl-decided-note", `审批状态：${statusFinal}`));
    } else {
      const approveBtn = el("button", "btn btn-approve", "批准执行删除");
      approveBtn.type = "button";
      const rejectBtn = el("button", "btn btn-danger", "拒绝拦截");
      rejectBtn.type = "button";

      async function submitDecision(approve) {
        approveBtn.disabled = true;
        rejectBtn.disabled = true;
        els.runStateIndicator.textContent = approve ? "已批准，正在从检查点续跑…" : "已拒绝，正在安全收尾…";
        try {
          const endpoint = approve ? "approve" : "reject";
          await apiFetch(`/api/v1/runs/${encodeURIComponent(runId)}/${endpoint}`, {
            method: "POST",
            body: { approval_id: approval.id },
          });
          markHitlCardDecided(
            approval.id,
            approve ? "人类已批准（执行续跑中）" : "人类已拒绝（目标已保护）"
          );
          if (state.activeRunId === runId && !state.eventSource) {
            state.sseRetries = 0;
            connectStream(runId);
          }
          refreshAudit();
        } catch (err) {
          approveBtn.disabled = false;
          rejectBtn.disabled = false;
          els.runStateIndicator.textContent = `审批提交失败：${err.message}`;
        }
      }

      approveBtn.addEventListener("click", () => submitDecision(true));
      rejectBtn.addEventListener("click", () => submitDecision(false));
      actions.appendChild(approveBtn);
      actions.appendChild(rejectBtn);
    }

    card.appendChild(actions);
    els.chatFeed.appendChild(card);
    els.chatFeed.scrollTop = els.chatFeed.scrollHeight;
  }

  function appendTraceCard(title, riskLevel, thought, payloadObj) {
    const card = el("div", "trace-step");
    const top = el("div", "trace-step-header");
    top.appendChild(el("strong", "", title));
    top.appendChild(el("span", riskBadgeClass(riskLevel), riskLevel));
    card.appendChild(top);
    if (thought) {
      card.appendChild(el("p", "trace-thought", thought));
    }
    if (payloadObj !== undefined && payloadObj !== null) {
      const text = typeof payloadObj === "string"
        ? payloadObj
        : JSON.stringify(payloadObj, null, 2);
      card.appendChild(el("pre", "code-block", text));
    }
    els.traceList.appendChild(card);
    els.traceList.scrollTop = els.traceList.scrollHeight;
  }

  function closeStream() {
    if (state.reconnectTimer) {
      clearTimeout(state.reconnectTimer);
      state.reconnectTimer = null;
    }
    if (state.eventSource) {
      state.eventSource.close();
      state.eventSource = null;
    }
  }

  async function syncRunFallback(runId) {
    if (state.activeRunId !== runId) return;
    try {
      const detail = await apiFetch(`/api/v1/runs/${encodeURIComponent(runId)}`);
      if (state.activeRunId !== runId) return;
      if (detail.status === "COMPLETED") {
        appendChatCard("assistant", `LabFlow Agent（共 ${detail.step_count} 步）`, detail.final_answer || "", true);
        els.runStateIndicator.textContent = "已完成（断线同步恢复）";
        els.sendBtn.disabled = false;
        refreshAllPanels();
      } else if (detail.status === "FAILED") {
        appendSecurityAlert({
          alert: "RUN_FAILED",
          message: detail.error_msg || "运行已中止",
          patterns: ["FAILED"],
          tool_name: "harness_loop",
        });
        els.runStateIndicator.textContent = "已中止";
        els.sendBtn.disabled = false;
        refreshAllPanels();
      } else if (detail.status === "WAITING_APPROVAL" && detail.pending_approval) {
        appendHitlCard(runId, detail.pending_approval);
        els.runStateIndicator.textContent = "已暂停：等待人工审批（HITL）";
      } else {
        els.runStateIndicator.textContent = `连接已断开（当前状态：${detail.status}）`;
        els.sendBtn.disabled = false;
      }
    } catch {
      els.runStateIndicator.textContent = "SSE 连接断开且状态恢复失败，请刷新重试";
      els.sendBtn.disabled = false;
    }
  }

  function connectStream(runId) {
    closeStream();
    const url = `/api/v1/runs/${encodeURIComponent(runId)}/stream?after_seq=${state.lastSeq}`;
    const es = new EventSource(url);
    state.eventSource = es;

    const handleEvent = (raw) => {
      if (state.activeRunId !== runId) return;
      state.sseRetries = 0;
      let envelope;
      try {
        envelope = JSON.parse(raw.data);
      } catch {
        return;
      }
      if (envelope.seq <= state.lastSeq) return;
      state.lastSeq = envelope.seq;
      const type = envelope.event_type;
      const p = envelope.payload || {};

      if (type === "run_started") {
        updateStatusBar(null, p.untrusted_nonce);
        els.runStateIndicator.textContent = `运行中（${p.model || "demo"}）`;
      } else if (type === "tool_call") {
        updateStatusBar(p.status_bar);
        appendTraceCard(
          `Step ${p.step} · 调用 ${p.tool_name}`,
          p.risk_level || "READ",
          p.thought || "",
          p.args
        );
      } else if (type === "security_alert") {
        appendSecurityAlert(p);
        appendTraceCard(
          `Step ${p.step} · 安全告警 ${p.alert}`,
          "DANGEROUS",
          p.message || "",
          { patterns: p.patterns, tool: p.tool_name }
        );
      } else if (type === "step_error") {
        appendTraceCard(
          `Step ${p.step} · 步骤异常（连续错误 ${p.consecutive_errors || 1}）`,
          "DANGEROUS",
          p.error || "步骤执行出错",
          null
        );
        els.runStateIndicator.textContent = `步骤异常，继续重试中（第 ${p.step} 步）`;
      } else if (type === "tool_result") {
        updateStatusBar(p.status_bar);
        appendTraceCard(
          `Step ${p.step} · 观测返回 ${p.tool_name}`,
          p.risk_level || "READ",
          p.injection_detected ? "已触发提示注入隔离告警并封装进 Nonce 数据笼" : "已封装进不可信数据笼并压缩",
          p.result_preview
        );
      } else if (type === "hitl_required") {
        updateStatusBar(p.status_bar);
        els.runStateIndicator.textContent = "已暂停：等待人工审批（HITL）";
        if (p.approval) {
          appendHitlCard(runId, p.approval);
        }
        refreshRunHistory(runId);
        refreshAudit();
      } else if (type === "hitl_decided") {
        els.runStateIndicator.textContent = p.approved ? "人类已批准，继续执行中…" : "人类已拒绝，生成报告中…";
        if (p.approval_id) {
          markHitlCardDecided(
            p.approval_id,
            p.approved ? "人类已批准（执行续跑中）" : "人类已拒绝（目标已保护）"
          );
        }
      } else if (type === "completed") {
        updateStatusBar(p.status_bar);
        appendChatCard("assistant", `LabFlow Agent（共 ${p.step} 步）`, p.final_answer || "", true);
        els.runStateIndicator.textContent = "已完成";
        els.sendBtn.disabled = false;
        closeStream();
        refreshAllPanels();
      } else if (type === "failed") {
        // 同步禁用当前运行中仍处于待决状态的 HITL 审批按钮（如审批超时）
        els.chatFeed.querySelectorAll(".hitl-card").forEach((card) => {
          const actions = card.querySelector(".hitl-actions");
          if (actions && actions.querySelector("button")) {
            clearNode(actions);
            actions.appendChild(el("span", "hitl-decided-note", "审批已中止或超时失效"));
          }
        });
        appendSecurityAlert({
          alert: p.code || "RUN_FAILED",
          message: p.error || "运行失败",
          patterns: [p.code || "FAILED"],
          tool_name: "harness_loop",
        });
        els.runStateIndicator.textContent = "已中止";
        els.sendBtn.disabled = false;
        closeStream();
        refreshAllPanels();
      }
    };

    for (const evName of [
      "run_started",
      "tool_call",
      "tool_result",
      "security_alert",
      "hitl_required",
      "hitl_decided",
      "step_error",
      "completed",
      "failed",
    ]) {
      es.addEventListener(evName, handleEvent);
    }

    es.onerror = () => {
      if (state.activeRunId !== runId || state.eventSource !== es) return;
      closeStream();
      if (state.sseRetries < 3) {
        state.sseRetries += 1;
        els.runStateIndicator.textContent = `SSE 连接中断，正在断线续传（${state.sseRetries}/3）…`;
        state.reconnectTimer = setTimeout(() => {
          if (state.activeRunId === runId) {
            connectStream(runId);
          }
        }, 1200 * state.sseRetries);
      } else {
        els.runStateIndicator.textContent = "SSE 重连超限，正在拉取最新状态…";
        syncRunFallback(runId);
      }
    };
  }

  async function startPromptRun(promptText) {
    const clean = promptText.trim();
    if (!clean || state.isSubmitting) return;
    state.isSubmitting = true;
    const epoch = ++state.requestEpoch;
    closeStream();
    state.lastSeq = 0;
    state.sseRetries = 0;
    els.sendBtn.disabled = true;
    els.runStateIndicator.textContent = "正在创建运行…";

    clearNode(els.chatFeed);
    clearNode(els.traceList);
    appendChatCard("user", "你（操作者）", clean, false);

    try {
      const summary = await apiFetch("/api/v1/runs", {
        method: "POST",
        body: { prompt: clean, session_id: "web-console" },
      });
      if (state.requestEpoch !== epoch) return;
      state.activeRunId = summary.id;
      connectStream(summary.id);
      refreshRunHistory(summary.id);
    } catch (err) {
      if (state.requestEpoch === epoch) {
        els.runStateIndicator.textContent = `启动失败：${err.message}`;
        els.sendBtn.disabled = false;
      }
    } finally {
      state.isSubmitting = false;
    }
  }

  async function loadHistoricalRun(runId) {
    if (!runId) return;
    const epoch = ++state.requestEpoch;
    closeStream();
    try {
      const detail = await apiFetch(`/api/v1/runs/${encodeURIComponent(runId)}`);
      if (state.requestEpoch !== epoch) return;
      state.activeRunId = detail.id;
      state.lastSeq = Number(detail.last_seq || 0);
      state.sseRetries = 0;
      clearNode(els.chatFeed);
      clearNode(els.traceList);

      appendChatCard("user", `历史运行 · ${detail.id}`, detail.user_prompt, false);
      updateStatusBar(
        {
          step: detail.step_count,
          max_steps: detail.max_steps,
          remaining_budget: Math.max(0, detail.max_steps - detail.step_count),
          loaded_skills: detail.loaded_skills,
          now_beijing: String(detail.updated_at || "").slice(0, 19),
        },
        "--"
      );

      for (const s of detail.steps || []) {
        if (s.tool_name) {
          const risk = s.role === "hitl_pause" ? "DANGEROUS" : (TOOL_RISK_MAP[s.tool_name] || "READ");
          appendTraceCard(
            `Step ${s.step_index} · ${s.tool_name}`,
            risk,
            s.thought || "",
            s.tool_result_compressed || s.tool_args
          );
        }
      }

      if (detail.pending_approval) {
        appendHitlCard(detail.id, detail.pending_approval);
      }
      if (detail.final_answer) {
        appendChatCard("assistant", `LabFlow Agent（${detail.status}）`, detail.final_answer, true);
      } else if (detail.error_msg) {
        appendSecurityAlert({ alert: "RUN_FAILED", message: detail.error_msg, patterns: [detail.status] });
      }

      const isActive = detail.status === "RUNNING" || detail.status === "WAITING_APPROVAL";
      els.sendBtn.disabled = isActive;
      els.runStateIndicator.textContent = `状态：${STATUS_LABEL_MAP[detail.status] || detail.status}`;
      if (isActive) {
        // 携带 detail.last_seq 增量订阅，彻底避免已渲染步骤重复回放
        connectStream(detail.id);
      }
    } catch (err) {
      if (state.requestEpoch === epoch) {
        els.runStateIndicator.textContent = `加载失败：${err.message}`;
        els.sendBtn.disabled = false;
      }
    }
  }

  async function refreshHealth() {
    try {
      const h = await apiFetch("/api/v1/health");
      if (h.session_required && h.session_active) {
        signedIn = true;
        sessionButton.classList.remove("is-hidden");
        sessionButton.textContent = "退出登录";
      }
      els.pillLlm.textContent = `LLM: ${h.llm_mode} (${h.llm_model})`;
      els.pillLlm.className = "pill pill-ok";
      const reachable = Boolean(h.labflow_upstream && h.labflow_upstream.reachable);
      els.pillLabflow.textContent = `LabFlow: ${h.labflow_mode} · ${reachable ? "已连通" : "未连接"}`;
      els.pillLabflow.className = reachable ? "pill pill-ok" : "pill pill-warn";
      const saved = h.skills_tokens ? h.skills_tokens.saved : 0;
      els.pillTokens.textContent = `Skills 估算节省 ${saved} Tokens`;
    } catch {
      els.pillLlm.textContent = "健康检查失败";
    }
  }

  const STATUS_LABEL_MAP = {
    PENDING: "排队中",
    RUNNING: "运行中",
    WAITING_APPROVAL: "待审批",
    COMPLETED: "已完成",
    FAILED: "已中止",
  };

  async function refreshRunHistory(selectedId = null) {
    try {
      const runs = await apiFetch("/api/v1/runs?limit=20");
      clearNode(els.historySelect);
      const placeholder = el("option", "", runs.length ? `历史运行（共 ${runs.length} 条）` : "历史运行（暂无）");
      placeholder.value = "";
      els.historySelect.appendChild(placeholder);
      for (const r of runs) {
        const tag = STATUS_LABEL_MAP[r.status] || r.status;
        const snippet = r.user_prompt.length > 9 ? `${r.user_prompt.slice(0, 9)}…` : r.user_prompt;
        const opt = el("option", "", `[${tag}] ${snippet}`);
        opt.value = r.id;
        if (selectedId && r.id === selectedId) opt.selected = true;
        els.historySelect.appendChild(opt);
      }
    } catch {
      // ignore transient history poll errors
    }
  }

  async function refreshSkills() {
    try {
      const data = await apiFetch("/api/v1/skills");
      const m = data.metrics || { l1_tokens: 0, full_tokens: 1, saved_tokens: 0, saved_percent: 0 };
      els.skillsSavedBadge.textContent = `估算节省 ${m.saved_percent}% (${m.saved_tokens} Tokens)`;
      els.skillsTokenCaption.textContent =
        `L1 目录约 ${m.l1_tokens} Tokens（完整技能文本约 ${m.full_tokens} Tokens）`;
      els.skillsTokenProgress.max = Math.max(1, m.full_tokens);
      els.skillsTokenProgress.value = m.l1_tokens;

      clearNode(els.skillsCatalog);
      for (const skill of data.skills || []) {
        const card = el("div", "item-card");
        const top = el("div", "item-card-top");
        top.appendChild(el("h3", "item-title", `${skill.name} · ${skill.title}`));
        top.appendChild(el("span", "badge badge-read", `估算 L1 ${skill.l1_tokens} / 全量 ${skill.total_tokens} tok`));
        card.appendChild(top);
        card.appendChild(el("p", "item-desc", skill.when_to_use));

        const btnRow = el("div", "btn-row");
        const l2Btn = el("button", "btn btn-secondary btn-sm", "按需查看 L2 SKILL.md");
        l2Btn.type = "button";
        l2Btn.addEventListener("click", () => inspectSkill(skill.name, null));
        btnRow.appendChild(l2Btn);

        for (const ref of skill.references || []) {
          const l3Btn = el("button", "btn btn-ghost btn-sm", `L3: ${ref}`);
          l3Btn.type = "button";
          l3Btn.addEventListener("click", () => inspectSkill(skill.name, ref));
          btnRow.appendChild(l3Btn);
        }
        card.appendChild(btnRow);
        els.skillsCatalog.appendChild(card);
      }
    } catch (err) {
      clearNode(els.skillsCatalog);
      els.skillsCatalog.appendChild(el("p", "muted-note", `加载技能失败：${err.message}`));
    }
  }

  async function inspectSkill(name, ref) {
    clearNode(els.skillPreview);
    els.skillPreview.appendChild(el("p", "muted-note", "正在按需加载技能正文…"));
    try {
      const qs = ref ? `?ref=${encodeURIComponent(ref)}` : "";
      const loaded = await apiFetch(`/api/v1/skills/${encodeURIComponent(name)}${qs}`);
      clearNode(els.skillPreview);
      const header = el("div", "telemetry-header");
      header.appendChild(
        el("span", "telemetry-label", `${loaded.name} · ${loaded.level}${loaded.reference_file ? " / " + loaded.reference_file : ""}`)
      );
      header.appendChild(el("span", "badge badge-write", `约 ${loaded.tokens} Tokens`));
      els.skillPreview.appendChild(header);
      els.skillPreview.appendChild(renderSafeMarkdown(loaded.content));
      els.skillPreview.scrollIntoView({ behavior: "smooth", block: "nearest" });
    } catch (err) {
      clearNode(els.skillPreview);
      els.skillPreview.appendChild(el("p", "muted-note", `加载失败：${err.message}`));
    }
  }

  function renderWikiItems(items) {
    clearNode(els.wikiList);
    if (!items || items.length === 0) {
      els.wikiList.appendChild(el("p", "muted-note", "未检索到匹配的知识库文档。"));
      return;
    }
    for (const item of items) {
      const card = el("div", "item-card");
      const top = el("div", "item-card-top");
      top.appendChild(el("h3", "item-title", item.title));
      const badges = el("div", "btn-row");
      badges.appendChild(el("span", item.source_type === "wiki" ? "badge badge-write" : "badge badge-read", item.source_type));
      if (item.has_conflict) {
        badges.appendChild(el("span", "badge badge-dangerous", "含事实冲突"));
      }
      top.appendChild(badges);
      card.appendChild(top);
      card.appendChild(el("p", "item-desc", item.snippet || item.excerpt || ""));

      const btnRow = el("div", "btn-row");
      const viewBtn = el("button", "btn btn-secondary btn-sm", `查看正文 (${item.slug})`);
      viewBtn.type = "button";
      viewBtn.addEventListener("click", () => loadWikiDetail(item.slug));
      btnRow.appendChild(viewBtn);
      card.appendChild(btnRow);
      els.wikiList.appendChild(card);
    }
  }

  async function refreshWiki() {
    try {
      const data = await apiFetch("/api/v1/wiki");
      renderWikiItems(data.docs || []);
    } catch (err) {
      clearNode(els.wikiList);
      els.wikiList.appendChild(el("p", "muted-note", `加载 Wiki 失败：${err.message}`));
    }
  }

  async function loadWikiDetail(slug) {
    clearNode(els.wikiDetail);
    els.wikiDetail.appendChild(el("p", "muted-note", "正在读取文档正文…"));
    try {
      const doc = await apiFetch(`/api/v1/wiki/${encodeURIComponent(slug)}`);
      clearNode(els.wikiDetail);
      const top = el("div", "telemetry-header");
      top.appendChild(el("span", "telemetry-label", `${doc.title} (${doc.slug})`));
      if (doc.has_conflict) {
        top.appendChild(el("span", "badge badge-dangerous", "CONFLICT 待人工裁决"));
      }
      els.wikiDetail.appendChild(top);
      els.wikiDetail.appendChild(renderSafeMarkdown(doc.body));
      els.wikiDetail.scrollIntoView({ behavior: "smooth", block: "nearest" });
    } catch (err) {
      clearNode(els.wikiDetail);
      els.wikiDetail.appendChild(el("p", "muted-note", `读取失败：${err.message}`));
    }
  }

  async function refreshAudit() {
    try {
      const data = await apiFetch("/api/v1/audit?limit=40");
      clearNode(els.mcpPendingBox);
      const mcpPending = (data.approvals || []).filter(
        (a) => a.source === "mcp_stdio" && a.status === "PENDING"
      );
      for (const apr of mcpPending) {
        const card = el("div", "hitl-card");
        card.appendChild(el("h3", "hitl-title", `外部 MCP 待审批单：${apr.id}`));
        card.appendChild(el("p", "item-desc", `${apr.tool_name} · ${JSON.stringify(apr.args)}`));
        card.appendChild(el("pre", "code-block", JSON.stringify(apr.preview, null, 2)));
        card.appendChild(el("p", "item-desc", "推荐由受信终端执行 approve。仅在宿主支持模型外注入时签发，切勿将令牌发给模型。"));
        const issueBtn = el("button", "btn btn-approve btn-sm", "签发一次性 confirm_token");
        issueBtn.type = "button";
        const errSlot = el("p", "alert-desc is-hidden");
        errSlot.setAttribute("role", "alert");

        issueBtn.addEventListener("click", async () => {
          issueBtn.disabled = true;
          errSlot.classList.add("is-hidden");
          try {
            const res = await apiFetch(`/api/v1/approvals/${encodeURIComponent(apr.id)}/issue-token`, {
              method: "POST",
            });
            const output = el("pre", "code-block", res.confirm_token);
            card.appendChild(output);
            window.setTimeout(() => { output.textContent = "令牌已隐藏"; }, 30000);
          } catch (err) {
            issueBtn.disabled = false;
            errSlot.textContent = `签发失败：${err.message}`;
            errSlot.classList.remove("is-hidden");
          }
        });
        card.appendChild(issueBtn);
        card.appendChild(errSlot);
        els.mcpPendingBox.appendChild(card);
      }

      clearNode(els.auditList);
      const logs = data.logs || [];
      if (logs.length === 0) {
        els.auditList.appendChild(el("p", "muted-note", "暂无安全审计日志。"));
      }
      for (const entry of logs) {
        const card = el("div", "item-card");
        const top = el("div", "item-card-top");
        top.appendChild(el("strong", "", `${entry.action} · ${entry.tool_name}`));
        top.appendChild(el("span", riskBadgeClass(entry.risk_level), entry.risk_level));
        card.appendChild(top);
        card.appendChild(
          el("p", "mono-muted", `${String(entry.created_at || "").slice(0, 19)} · ${JSON.stringify(entry.detail)}`)
        );
        els.auditList.appendChild(card);
      }
    } catch (err) {
      clearNode(els.auditList);
      els.auditList.appendChild(el("p", "muted-note", `刷新审计日志失败：${err.message}`));
    }
  }

  async function refreshMcpConfig() {
    try {
      const data = await apiFetch("/api/v1/mcp-config");
      state.mcpConfigText = JSON.stringify(data.config_json, null, 2);
      els.mcpConfigPre.textContent = state.mcpConfigText;
    } catch {
      els.mcpConfigPre.textContent = "无法加载 MCP 配置模板";
    }
  }

  function refreshAllPanels() {
    refreshHealth();
    refreshRunHistory(state.activeRunId);
    refreshWiki();
    refreshAudit();
  }

  // WAI-ARIA APG Tabs 键盘无障碍导航（ArrowLeft / ArrowRight / Home / End）
  const tabs = Array.from(document.querySelectorAll('[role="tab"]'));
  const panels = Array.from(document.querySelectorAll('[role="tabpanel"]'));

  function activateTab(targetTab) {
    for (const t of tabs) {
      const selected = t === targetTab;
      t.classList.toggle("is-active", selected);
      t.setAttribute("aria-selected", selected ? "true" : "false");
      t.tabIndex = selected ? 0 : -1;
    }
    const targetPanelId = targetTab.getAttribute("aria-controls");
    for (const p of panels) {
      p.classList.toggle("is-hidden", p.id !== targetPanelId);
    }
    if (targetPanelId === "panel-skills") refreshSkills();
    if (targetPanelId === "panel-wiki") refreshWiki();
    if (targetPanelId === "panel-audit") refreshAudit();
  }

  tabs.forEach((tab, idx) => {
    tab.addEventListener("click", () => activateTab(tab));
    tab.addEventListener("keydown", (ev) => {
      let targetIdx = null;
      if (ev.key === "ArrowRight") targetIdx = (idx + 1) % tabs.length;
      else if (ev.key === "ArrowLeft") targetIdx = (idx - 1 + tabs.length) % tabs.length;
      else if (ev.key === "Home") targetIdx = 0;
      else if (ev.key === "End") targetIdx = tabs.length - 1;
      if (targetIdx !== null) {
        ev.preventDefault();
        activateTab(tabs[targetIdx]);
        tabs[targetIdx].focus();
      }
    });
  });

  // 快捷场景按钮
  document.querySelectorAll(".scenario-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      if (state.isSubmitting) return;
      const prompt = btn.getAttribute("data-prompt") || "";
      els.promptInput.value = prompt;
      startPromptRun(prompt);
    });
  });

  // 表单提交与 Enter 快捷发送
  els.promptForm.addEventListener("submit", (ev) => {
    ev.preventDefault();
    startPromptRun(els.promptInput.value);
  });

  els.promptInput.addEventListener("keydown", (ev) => {
    if (ev.key === "Enter" && !ev.shiftKey && !ev.isComposing && ev.keyCode !== 229) {
      ev.preventDefault();
      startPromptRun(els.promptInput.value);
    }
  });

  els.historySelect.addEventListener("change", () => {
    if (els.historySelect.value) {
      loadHistoricalRun(els.historySelect.value);
    }
  });

  // Wiki 搜索
  els.wikiSearchForm.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const q = els.wikiSearchInput.value.trim();
    if (!q) {
      refreshWiki();
      return;
    }
    try {
      const res = await apiFetch("/api/v1/wiki/search", {
        method: "POST",
        body: { query: q, top_k: 8 },
      });
      renderWikiItems(res.hits || []);
    } catch (err) {
      clearNode(els.wikiList);
      els.wikiList.appendChild(el("p", "muted-note", `检索失败：${err.message}`));
    }
  });

  document.getElementById("wiki-sync-btn").addEventListener("click", async (event) => {
    const btn = event.currentTarget;
    btn.disabled = true;
    try {
      const stats = await apiFetch("/api/v1/wiki/sync", { method: "POST" });
      els.wikiSearchInput.value = "";
      await refreshWiki();
      els.wikiDetail.textContent = "已索引 " + stats.indexed + " 份可读取的材料。";
    } catch (error) {
      els.wikiDetail.textContent = "同步失败：" + error.message;
    } finally {
      btn.disabled = false;
    }
  });

  els.wikiResetBtn.addEventListener("click", () => {
    els.wikiSearchInput.value = "";
    refreshWiki();
  });

  els.refreshAuditBtn.addEventListener("click", () => refreshAudit());

  els.copyMcpBtn.addEventListener("click", async () => {
    if (!state.mcpConfigText) return;
    try {
      await navigator.clipboard.writeText(state.mcpConfigText);
      els.copyMcpBtn.textContent = "已复制";
    } catch {
      els.copyMcpBtn.textContent = "复制失败";
    } finally {
      setTimeout(() => {
        els.copyMcpBtn.textContent = "复制 JSON";
      }, 1500);
    }
  });

  // ---- 网页内快捷 API 配置弹窗 ----
  function showCfgFeedback(message, kind = "info") {
    els.cfgFeedback.textContent = message;
    els.cfgFeedback.className =
      kind === "ok"
        ? "cfg-feedback cfg-feedback-ok"
        : kind === "err"
          ? "cfg-feedback cfg-feedback-err"
          : "cfg-feedback";
  }

  function syncCfgFieldStates() {
    const isDemo = els.cfgMode.value === "demo";
    els.cfgBaseUrl.disabled = isDemo;
    els.cfgModel.disabled = isDemo;
    els.cfgApiKey.disabled = isDemo || els.cfgClearKey.checked;
    els.cfgToggleKeyBtn.disabled = els.cfgApiKey.disabled;
  }

  function populateSettingsDialog(cfg) {
    els.cfgMode.value = cfg.llm_mode || "demo";
    els.cfgBaseUrl.value = cfg.llm_base_url || "https://api.deepseek.com/v1";
    els.cfgModel.value = cfg.llm_model || "deepseek-chat";
    els.cfgApiKey.value = "";
    els.cfgApiKey.type = "password";
    els.cfgToggleKeyBtn.textContent = "显示";
    els.cfgClearKey.checked = false;
    els.cfgPersistEnv.checked = false;

    if (cfg.has_api_key) {
      els.cfgKeyStatus.textContent = `当前已保存密钥（${cfg.api_key_masked}）；仅同一端点可留空复用`;
      els.cfgApiKey.placeholder = `已配置 (${cfg.api_key_masked})，仅同一端点可复用`;
      els.cfgClearKeyRow.classList.remove("is-hidden");
    } else {
      els.cfgKeyStatus.textContent = "当前未配置外部 API Key（离线 Demo 或本机 Ollama 无需密钥）";
      els.cfgApiKey.placeholder = "sk-...（本机 Ollama 可留空）";
      els.cfgClearKeyRow.classList.add("is-hidden");
    }

    clearNode(els.cfgPresetBar);
    for (const preset of cfg.presets || []) {
      const btn = el("button", "btn btn-secondary btn-sm", preset.label);
      btn.type = "button";
      btn.addEventListener("click", () => {
        els.cfgApiKey.value = "";
        els.cfgClearKey.checked = false;
        els.cfgMode.value = preset.llm_mode;
        els.cfgBaseUrl.value = preset.llm_base_url;
        els.cfgModel.value = preset.llm_model;
        syncCfgFieldStates();
        showCfgFeedback(`已填入「${preset.label}」模板，请补充 API Key（若需要）后保存。`, "info");
      });
      els.cfgPresetBar.appendChild(btn);
    }
    syncCfgFieldStates();
  }

  async function openSettingsDialog() {
    els.cfgFeedback.className = "cfg-feedback is-hidden";
    try {
      const cfg = await apiFetch("/api/v1/llm-config");
      populateSettingsDialog(cfg);
    } catch (err) {
      showCfgFeedback(`加载当前配置失败：${err.message}`, "err");
    }
    if (typeof els.settingsDialog.showModal === "function") {
      els.settingsDialog.showModal();
    } else {
      els.settingsDialog.setAttribute("open", "open");
    }
  }

  function closeSettingsDialog() {
    if (typeof els.settingsDialog.close === "function") {
      els.settingsDialog.close();
    } else {
      els.settingsDialog.removeAttribute("open");
    }
  }

  els.openApiSettingsBtn.addEventListener("click", () => openSettingsDialog());
  els.cfgCancelBtn.addEventListener("click", () => closeSettingsDialog());
  els.cfgCloseBtn.addEventListener("click", () => closeSettingsDialog());
  els.cfgMode.addEventListener("change", () => syncCfgFieldStates());
  els.cfgClearKey.addEventListener("change", () => {
    els.cfgApiKey.value = "";
    syncCfgFieldStates();
  });
  els.cfgBaseUrl.addEventListener("input", () => {
    els.cfgApiKey.value = "";
    showCfgFeedback("地址已改变，需重新输入密钥或明确清除。自定义地址需管理员批准。");
  });
  els.settingsDialog.addEventListener("close", () => { els.cfgApiKey.value = ""; });

  els.settingsDialog.addEventListener("click", (ev) => {
    if (ev.target === els.settingsDialog) {
      closeSettingsDialog();
    }
  });

  els.cfgToggleKeyBtn.addEventListener("click", () => {
    const showing = els.cfgApiKey.type === "text";
    els.cfgApiKey.type = showing ? "password" : "text";
    els.cfgToggleKeyBtn.textContent = showing ? "显示" : "隐藏";
  });

  els.cfgTestBtn.addEventListener("click", async () => {
    els.cfgSaveBtn.disabled = els.cfgTestBtn.disabled = true;
    showCfgFeedback("正在探测目标 API 连通性（GET /models）…", "info");
    try {
      const res = await apiFetch("/api/v1/llm-config/test", {
        method: "POST",
        body: {
          llm_mode: els.cfgMode.value,
          llm_base_url: els.cfgBaseUrl.value.trim(),
          llm_model: els.cfgModel.value.trim(),
          llm_api_key: els.cfgApiKey.value || null,
          clear_api_key: els.cfgClearKey.checked,
        },
      });
      showCfgFeedback(res.message || "检测完成", res.reachable ? "ok" : "err");
    } catch (err) {
      showCfgFeedback(`连通性检测失败：${err.message}`, "err");
    } finally {
      els.cfgSaveBtn.disabled = els.cfgTestBtn.disabled = false;
    }
  });

  els.settingsForm.addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const wasPersisted = els.cfgPersistEnv.checked;
    els.cfgTestBtn.disabled = els.cfgSaveBtn.disabled = true;
    showCfgFeedback("正在校验并热切换推理引擎…", "info");
    try {
      const updated = await apiFetch("/api/v1/llm-config", {
        method: "POST",
        body: {
          llm_mode: els.cfgMode.value,
          llm_base_url: els.cfgBaseUrl.value.trim(),
          llm_model: els.cfgModel.value.trim(),
          llm_api_key: els.cfgApiKey.value || null,
          clear_api_key: els.cfgClearKey.checked,
          persist_to_env: wasPersisted,
        },
      });
      populateSettingsDialog(updated);
      await refreshHealth();
      refreshAudit();
      const persistNote = wasPersisted ? "（已写入本地 .env）" : "（当前进程热生效）";
      showCfgFeedback(
        `已切换为 ${updated.llm_mode} · ${updated.active_model_name}${persistNote}`,
        "ok"
      );
    } catch (err) {
      showCfgFeedback(`保存失败：${err.message}`, "err");
    } finally {
      els.cfgTestBtn.disabled = els.cfgSaveBtn.disabled = false;
    }
  });

  // 页面卸载时主动关闭 SSE 连接，防止服务端队列泄漏
  window.addEventListener("pagehide", closeStream);
  window.addEventListener("beforeunload", closeStream);

  function loadPanels() {
    refreshAllPanels();
    refreshSkills();
    refreshMcpConfig();
  }
  loadPanels();
})();
