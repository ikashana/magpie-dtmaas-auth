/**
 * magpie-dtmaas-auth — Clean Magpie provider plugin for Ant Digital DTMaaS
 * (https://maas.antdigital.com)
 *
 * Combines the best patterns across the DTMaaS ecosystem without extra daemon helpers:
 * - Auth:
 *   1. API Key only (`sk-...`) for instant chat/model access.
 *   2. API Key + Console Cookie / tenantId (manual paste) for Credits balance.
 *   3. API Key + Local isolated Chrome/Edge CDP sign-in (zero paste, no helper server).
 * - Models:
 *   - Cursor-paginated `GET /v1/models?limit=100` (API limit max is 100), fallback to
 *     `GET /compatible-mode/v1/models`.
 *   - Parallel public catalog lookup (`model-service/public/page-list`) to tag limited-time
 *     free models (`free: true`, `tag: "限时免费"`), detect vision support, and filter out
 *     non-chat modalities (video/image/audio/decision/guardrail).
 * - Chat:
 *   - Direct OpenAI-compatible forwarding via `auth.loader.fetch` to
 *     `https://maas-api.antdigital.com/v1/chat/completions`.
 *   - Lightweight SSE TransformStream appends `data: [DONE]` when Ling streams finish
 *     cleanly without a terminal `[DONE]` frame.
 * - Usage:
 *   - Reads `GET /api/v1/tenants/{tenantId}/credit/plan/overview` using console session cookie.
 *   - Persists sanitized quota cache to disk (`dtmaas-usage-cache.json`) with 60s TTL and
 *     graceful stale fallback. Cookie expiry never marks the API Key login as expired.
 */

import { spawn } from "node:child_process"
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import { createServer } from "node:net"
import { homedir, tmpdir } from "node:os"
import { join as joinPath } from "node:path"

const PROVIDER = "dtmaas"
const API_BASE = "https://maas-api.antdigital.com/v1"
const OPENAI_MODELS_URL = "https://maas-api.antdigital.com/compatible-mode/v1/models"
const CONSOLE_BASE = "https://maas.antdigital.com"
const KEYS_URL = `${CONSOLE_BASE}/console/api-key`
const PUBLIC_CATALOG_URL = `${CONSOLE_BASE}/api/v1/model-service/public/page-list`
const SDK = "@ai-sdk/openai-compatible"
const UA = "magpie-dtmaas-auth/0.1.1"
const TIMEOUT_MS = 20_000
const USAGE_CACHE_TTL_MS = 60_000
const MAX_MODEL_PAGES = 20

const ICON =
  "data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA2NCA2NCI+PHJlY3Qgd2lkdGg9IjY0IiBoZWlnaHQ9IjY0IiByeD0iMTQiIGZpbGw9IiMyZjZiZmYiLz48cGF0aCBkPSJNMTQgNDVWMTloN2wxMSAxNSAxMS0xNWg3djI2aC03VjMwTDMyIDQyIDIxIDMwdjE1eiIgZmlsbD0iI2ZmZiIvPjwvc3ZnPg=="

// Put popular chat/coding models first (Magpie shows a featured subset by default).
const FEATURED_MODELS = [
  "deepseek-v4.1-flash-1214",
  "ling-3.2-air",
  "ling-3.2-flash",
  "qwen3-coder-flash",
  "glm-5.4",
]

const NON_CHAT_NAME_RE = /(?:^|[-_])(?:asr|audio|tts|embedding|rerank|image|video|decision|medguard)(?:[-_]|$)/i
const CHAT_SERIES_RE =
  /^(?:ling(?:dt|sante)?-\d|deepseek-(?:v\d|r\d|flash|chat|reasoner)|glm-\d|kimi-k\d|minimax-m\d|qwen(?:\d|-coder)|step-\d)/i
const VISION_NAME_RE = /^(?:ling-3\.2-(?:air|flash)|ling-3\.0-flash-vl|lingsante-3\.1-air-vl|qwen3-vl-plus|deepseek-v4\.1-flash)/i
const REASONING_NAME_RE = /^(?:ling-3\.|lingsante-3\.|deepseek-(?:v4|r\d)|glm-5|kimi-k[23]|minimax-m[234]|qwen3\.|qwen4|step-3\.)/i

// ---------------------------------------------------------------------------
// Generic helpers
// ---------------------------------------------------------------------------

function toNumber(v) {
  if (typeof v === "number" && Number.isFinite(v)) return v
  if (typeof v === "string" && v.trim() !== "") {
    const n = Number(v)
    if (Number.isFinite(n)) return n
  }
  return undefined
}

function fmtNum(n) {
  const x = toNumber(n)
  if (x === undefined) return String(n ?? "")
  return x.toLocaleString("en-US", { maximumFractionDigits: 2 })
}

function formatDateLabel(raw) {
  if (typeof raw !== "string" || !raw.trim()) return undefined
  return raw.trim()
}

function bearerHeaders(apiKey) {
  return {
    Authorization: `Bearer ${apiKey}`,
    Accept: "application/json",
    "User-Agent": UA,
  }
}

async function readJsonResponse(res) {
  const text = await res.text()
  let json = null
  try {
    json = text ? JSON.parse(text) : null
  } catch {
    json = null
  }
  return { text, json }
}

function unwrapConsole(json) {
  if (json == null || typeof json !== "object") return null
  if (json.success === false) {
    throw new Error(json.errorMsg || json.errorDetail || "DTMaaS console error")
  }
  if ("data" in json && json.data !== undefined) return json.data
  return json
}

function looksLikeConsoleSessionExpired(err, rawText = "") {
  const s = `${err?.message || ""} ${rawText}`
  return /HTTP 40[13]|Forbidden|Unauthorized|verifyUserSession|errorCode"?:\s*10002|<!doctype html|<html/i.test(s)
}

function safeAccountCacheKey(tenantId) {
  return String(tenantId || "default").replace(/[^a-zA-Z0-9_-]/g, "_").slice(0, 64)
}

// ---------------------------------------------------------------------------
// Disk cache for quota/credits (never stores cookies or API keys)
// ---------------------------------------------------------------------------

function resolveDataDir(pluginDir) {
  const candidates = []
  if (process.env.MAGPIE_DATA) candidates.push(process.env.MAGPIE_DATA)
  if (pluginDir) candidates.push(pluginDir)
  for (const dir of candidates) {
    try {
      if (dir && existsSync(dir)) return dir
    } catch {}
  }
  return pluginDir || null
}

function usageCachePath(dataDir) {
  return dataDir ? joinPath(dataDir, "dtmaas-usage-cache.json") : null
}

function readUsageCacheStore(dataDir) {
  const file = usageCachePath(dataDir)
  if (!file || !existsSync(file)) return {}
  try {
    const parsed = JSON.parse(readFileSync(file, "utf8"))
    return parsed && typeof parsed === "object" ? parsed : {}
  } catch {
    return {}
  }
}

function readUsageCacheEntry(dataDir, tenantId) {
  const store = readUsageCacheStore(dataDir)
  const entry = store[safeAccountCacheKey(tenantId)]
  if (!entry || typeof entry !== "object" || !entry.data || !Number.isFinite(entry.at)) return null
  return entry
}

function writeUsageCacheEntry(dataDir, tenantId, data) {
  const file = usageCachePath(dataDir)
  if (!file) return
  try {
    const store = readUsageCacheStore(dataDir)
    store[safeAccountCacheKey(tenantId)] = {
      at: Date.now(),
      data: {
        plan: data.plan,
        user: data.user,
        windows: data.windows,
      },
    }
    writeFileSync(file, JSON.stringify(store, null, 2), "utf8")
  } catch {
    // Non-fatal: cache write failure must not break usage display.
  }
}

// ---------------------------------------------------------------------------
// Model catalog & public metadata enrichment
// ---------------------------------------------------------------------------

async function fetchAnthropicModels(apiKey, { fetchImpl = fetch, signal } = {}) {
  const out = []
  const cursors = new Set()
  let afterId = ""
  for (let page = 0; page < MAX_MODEL_PAGES; page++) {
    const url = new URL(`${API_BASE}/models`)
    url.searchParams.set("limit", "100") // API rejects limit > 100 with HTTP 400
    if (afterId) url.searchParams.set("after_id", afterId)
    const res = await fetchImpl(url.toString(), {
      headers: bearerHeaders(apiKey),
      redirect: "error",
      signal: signal ?? AbortSignal.timeout(TIMEOUT_MS),
    })
    if (res.status === 401) {
      throw Object.assign(new Error("DTMaaS 拒绝了 API Key，请重新登录（HTTP 401）"), { signIn: "expired" })
    }
    const { text, json } = await readJsonResponse(res)
    if (!res.ok) {
      const msg = json?.error?.message || json?.errorMsg || text.slice(0, 160)
      throw new Error(`HTTP ${res.status}${msg ? ": " + msg : ""}`)
    }
    const items = Array.isArray(json?.data) ? json.data : null
    if (!items) throw new Error("/v1/models 返回格式异常")
    out.push(...items)
    if (!json.has_more) break
    const nextCursor = String(json.last_id || "").trim()
    if (!nextCursor || cursors.has(nextCursor)) break
    cursors.add(nextCursor)
    afterId = nextCursor
  }
  return out
}

async function fetchOpenAIModels(apiKey, { fetchImpl = fetch, signal } = {}) {
  const res = await fetchImpl(OPENAI_MODELS_URL, {
    headers: bearerHeaders(apiKey),
    redirect: "error",
    signal: signal ?? AbortSignal.timeout(TIMEOUT_MS),
  })
  if (res.status === 401) {
    throw Object.assign(new Error("DTMaaS 拒绝了 API Key，请重新登录（HTTP 401）"), { signIn: "expired" })
  }
  const { text, json } = await readJsonResponse(res)
  if (!res.ok) {
    const msg = json?.error?.message || json?.errorMsg || text.slice(0, 160)
    throw new Error(`HTTP ${res.status}${msg ? ": " + msg : ""}`)
  }
  const items = Array.isArray(json?.data) ? json.data : null
  if (!items) throw new Error("/compatible-mode/v1/models 返回格式异常")
  return items
}

async function listUpstreamModels(apiKey, opts = {}) {
  try {
    const list = await fetchAnthropicModels(apiKey, opts)
    if (list.length) return list
  } catch (err) {
    if (err?.signIn === "expired") throw err
    // Fall back to OpenAI-compatible list below.
    try {
      const fallbackList = await fetchOpenAIModels(apiKey, opts)
      if (fallbackList.length) return fallbackList
    } catch (err2) {
      if (err2?.signIn === "expired") throw err2
      throw new Error(`模型列表均失败（v1: ${err.message}；compatible-mode: ${err2.message}）`)
    }
    throw err
  }
  return fetchOpenAIModels(apiKey, opts)
}

async function fetchPublicCatalog({ fetchImpl = fetch, freeOnly = false, signal } = {}) {
  const map = new Map()
  for (let page = 1; page <= 10; page++) {
    const url = new URL(PUBLIC_CATALOG_URL)
    if (freeOnly) url.searchParams.set("free", "true")
    url.searchParams.set("page", String(page))
    url.searchParams.set("pageSize", "100")
    const res = await fetchImpl(url.toString(), {
      headers: { Accept: "application/json", "User-Agent": UA },
      signal: signal ?? AbortSignal.timeout(TIMEOUT_MS),
    })
    if (!res.ok) throw new Error(`public catalog HTTP ${res.status}`)
    const { json } = await readJsonResponse(res)
    const data = unwrapConsole(json)
    const items = Array.isArray(data?.items) ? data.items : []
    for (const item of items) {
      const name = String(item?.name || "").trim().toLowerCase()
      if (!name) continue
      map.set(name, item)
    }
    const total = toNumber(data?.total)
    if (!items.length || (total !== undefined && page * 100 >= total)) break
  }
  return map
}

function isChatModel(id, catalogEntry) {
  if (typeof id !== "string" || !/^[a-z0-9][a-z0-9._-]*$/i.test(id)) return false
  if (NON_CHAT_NAME_RE.test(id)) return false

  if (catalogEntry && typeof catalogEntry === "object") {
    const compat = catalogEntry.modelProtocolCompatibility
    if (compat && typeof compat === "object") {
      if (compat.openai_chat_completions === true) return true
      if (
        compat.openai_chat_completions === false &&
        compat["System One"] === true
      ) {
        return false
      }
      // Newly released chat models sometimes have every flag left false in the
      // public catalog. Only reject when another protocol is explicitly enabled;
      // otherwise fall through to modality type / model-series checks.
      const anyProtocolEnabled = Object.values(compat).some((v) => v === true)
      if (compat.openai_chat_completions === false && anyProtocolEnabled) return false
    }
    const type = String(catalogEntry.type || "").toUpperCase()
    if (["VIDEO_GENERATE", "IMAGE_GENERATE", "AUDIO_GENERATE"].includes(type)) return false
    if (["TEXT_GENERATE", "CODE_GENERATE", "VISUAL_UNDERSTANDING"].includes(type)) return true
  }

  return CHAT_SERIES_RE.test(id)
}

function normalizeModel(row, prev, catalogEntry, isFree) {
  if (!row || row.id == null) return null
  const id = String(row.id).trim()
  if (!id) return null
  const base = prev && typeof prev === "object" ? prev : {}

  const ctx = toNumber(
    row.max_input_tokens ?? row.context_length ?? row.context_window ?? catalogEntry?.contextLength,
  )
  const outMax = toNumber(
    row.max_tokens ?? row.max_output_tokens ?? row.max_output ?? catalogEntry?.maxCompletionTokens ?? catalogEntry?.maxTokens,
  )

  const limit = { ...(base.limit || {}) }
  if (ctx !== undefined && ctx > 0) {
    limit.context = ctx
    limit.input = ctx
  }
  if (outMax !== undefined && outMax > 0) {
    limit.output = outMax
  }

  const types = Array.isArray(catalogEntry?.typeList)
    ? catalogEntry.typeList.map((t) => String(t).toUpperCase())
    : String(catalogEntry?.type || "")
        .split(/\s+/)
        .map((t) => t.toUpperCase())
        .filter(Boolean)
  const supportsImage = types.includes("VISUAL_UNDERSTANDING") || VISION_NAME_RE.test(id)
  const supportsReasoning = REASONING_NAME_RE.test(id)

  const out = {
    id,
    name: row.display_name || catalogEntry?.displayName || row.name || base.name || id,
    api: { id, url: API_BASE, npm: SDK },
    limit,
    capabilities: {
      input: { text: true, ...(supportsImage ? { image: true } : {}) },
      output: { text: true },
      toolcall: true,
      reasoning: supportsReasoning,
      attachment: supportsImage,
    },
  }

  if (typeof row.created_at === "string" && /^\d{4}-\d{2}-\d{2}/.test(row.created_at)) {
    out.release_date = row.created_at.slice(0, 10)
  } else if (toNumber(row.created) !== undefined && Number(row.created) > 0) {
    out.release_date = new Date(Number(row.created) * 1000).toISOString().slice(0, 10)
  } else if (base.release_date) {
    out.release_date = base.release_date
  }

  if (isFree) {
    out.free = true
    out.tag = "限时免费"
  } else if (base.tag && base.tag !== "限时免费") {
    out.tag = base.tag
  }

  return out
}

function orderModelsObject(modelsMap) {
  const orderedIds = new Set([...FEATURED_MODELS, ...modelsMap.keys()])
  const entries = []
  for (const id of orderedIds) {
    if (modelsMap.has(id)) entries.push([id, modelsMap.get(id)])
  }
  return Object.fromEntries(entries)
}

// ---------------------------------------------------------------------------
// Streaming SSE fix for Ling models (append [DONE] only when cleanly finished)
// ---------------------------------------------------------------------------

function completeStream(response) {
  const decoder = new TextDecoder()
  const active = new Set()
  let pending = ""
  let finished = false
  let terminal = false

  function inspect(line) {
    if (terminal || !line.startsWith("data:")) return
    const data = line.slice(5).trim()
    if (data === "[DONE]") {
      terminal = true
      return
    }
    if (!data) return
    try {
      const event = JSON.parse(data)
      if (event.error) terminal = true
      for (const choice of event.choices ?? []) {
        const index = choice.index ?? 0
        if (choice.finish_reason) {
          if (choice.finish_reason === "error") terminal = true
          finished = true
          active.delete(index)
        } else {
          active.add(index)
        }
      }
    } catch {
      terminal = true
    }
  }

  const body = response.body.pipeThrough(
    new TransformStream({
      transform(chunk, controller) {
        controller.enqueue(chunk)
        const lines = (pending + decoder.decode(chunk, { stream: true })).split("\n")
        pending = lines.pop()
        for (const line of lines) inspect(line)
      },
      flush(controller) {
        const rest = pending + decoder.decode()
        if (rest.trim()) {
          for (const line of rest.split("\n")) inspect(line)
        }
        if (finished && !terminal && active.size === 0 && !rest.trim()) {
          controller.enqueue(new TextEncoder().encode("\ndata: [DONE]\n\n"))
        }
      },
    }),
  )

  const headers = new Headers(response.headers)
  headers.delete("content-length")
  headers.delete("content-encoding")
  return new Response(body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  })
}

async function sendChat(input, init) {
  const url = new URL(input instanceof Request ? input.url : input)
  if (url.origin + url.pathname !== `${API_BASE}/chat/completions`) {
    throw new Error("DTMaaS 插件只转发到官方对话接口 /v1/chat/completions")
  }
  const response = await fetch(input, { ...init, redirect: "error" })
  const isStream = response.headers.get("content-type")?.startsWith("text/event-stream")
  if (response.ok && isStream && response.body) return completeStream(response)
  return response
}

// ---------------------------------------------------------------------------
// Console Credits balance (usage)
// ---------------------------------------------------------------------------

async function fetchCreditOverview(tenantId, cookie, { fetchImpl = fetch, signal } = {}) {
  const url = `${CONSOLE_BASE}/api/v1/tenants/${encodeURIComponent(tenantId)}/credit/plan/overview`
  const res = await fetchImpl(url, {
    headers: {
      Accept: "application/json",
      Cookie: cookie,
      "User-Agent": UA,
      Referer: `${CONSOLE_BASE}/console/token-plan`,
    },
    redirect: "manual",
    signal: signal ?? AbortSignal.timeout(TIMEOUT_MS),
  })
  if (res.status >= 300 && res.status < 400) {
    throw new Error("HTTP 403: 控制台会话已跳转登录页")
  }
  const { text, json } = await readJsonResponse(res)
  if (!res.ok) {
    const msg = json?.errorMsg || json?.errorDetail || text.slice(0, 180)
    throw new Error(`HTTP ${res.status}${msg ? ": " + msg : ""}`)
  }
  if (!json && /<!doctype html|<html/i.test(text)) {
    throw new Error("HTTP 403: 返回了登录页 HTML，控制台 Cookie 已失效")
  }
  const data = unwrapConsole(json)
  if (!data || typeof data !== "object") {
    throw new Error("credit plan overview 返回格式异常")
  }
  return data
}

function usageFromOverview(d, tenantId) {
  const total = toNumber(d.totalCredit)
  const remaining = toNumber(d.totalRemainingCredit) ?? toNumber(d.totalRemainCredit)
  const used =
    toNumber(d.totalConsumedCredit) ??
    (total !== undefined && remaining !== undefined ? Math.max(0, total - remaining) : undefined)
  const monthly = toNumber(d.monthlyConsumedCredit)
  const windows = []

  if (remaining !== undefined) {
    const w = {
      name: "Credits",
      balance: remaining,
      balanceText: fmtNum(remaining),
      unit: "credits",
    }
    if (total !== undefined) w.limit = total
    windows.push(w)
  } else if (total !== undefined && used !== undefined) {
    windows.push({
      name: "Credits",
      used: total > 0 ? (100 * used) / total : 0,
      amount: used,
      limit: total,
      unit: "credits",
      display: `${fmtNum(used)} / ${fmtNum(total)} credits`,
    })
  }

  if (monthly !== undefined) {
    windows.push({
      name: "本月已消费 Credits",
      aside: true,
      display: `${fmtNum(monthly)} credits`,
    })
  }

  const packages = Array.isArray(d.activePackages) ? d.activePackages : []
  for (const p of packages) {
    if (!p || typeof p !== "object") continue
    const pTotal = toNumber(p.totalCredit)
    const pRemain = toNumber(p.remainingCredit)
    const pUsed =
      toNumber(p.usedCredit) ??
      (pTotal !== undefined && pRemain !== undefined ? Math.max(0, pTotal - pRemain) : undefined)
    const name = p.packageDisplayName || p.packageName || p.packageCode || "Credits 套餐"
    const w = { name, aside: true, unit: "credits" }
    if (pTotal !== undefined) w.limit = pTotal
    if (pUsed !== undefined) w.amount = pUsed
    if (pTotal !== undefined && pUsed !== undefined) {
      w.used = pTotal > 0 ? (100 * pUsed) / pTotal : 0
      w.display = `${fmtNum(pRemain ?? Math.max(0, pTotal - pUsed))} / ${fmtNum(pTotal)} credits`
    }
    const expireLabel = formatDateLabel(p.expireTime)
    if (expireLabel) {
      w.resetsAt = expireLabel
    } else {
      const expireDays = toNumber(p.expireDays)
      if (expireDays !== undefined) {
        w.resetsAt = new Date(Date.now() + expireDays * 86_400_000).toISOString()
      }
    }
    windows.push(w)
  }

  return {
    plan: "DTMaaS Token Plan",
    ...(tenantId ? { user: String(tenantId) } : {}),
    windows,
    signIn: "kept",
  }
}

// ---------------------------------------------------------------------------
// Local isolated Chrome/Edge CDP sign-in (no daemon helper required)
// ---------------------------------------------------------------------------

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

function browserCandidates() {
  const list = []
  if (process.env.MAGPIE_MAAS_BROWSER) list.push(process.env.MAGPIE_MAAS_BROWSER)
  if (process.platform === "win32") {
    const roots = [process.env.PROGRAMFILES, process.env["PROGRAMFILES(X86)"], process.env.LOCALAPPDATA].filter(Boolean)
    for (const root of roots) {
      list.push(joinPath(root, "Google", "Chrome", "Application", "chrome.exe"))
      list.push(joinPath(root, "Microsoft", "Edge", "Application", "msedge.exe"))
    }
  } else if (process.platform === "darwin") {
    list.push("/Applications/Google Chrome.app/Contents/MacOS/Google Chrome")
    list.push("/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge")
  } else {
    list.push("/usr/bin/google-chrome", "/usr/bin/chromium", "/usr/bin/chromium-browser", "/usr/bin/microsoft-edge")
  }
  return [...new Set(list)]
}

function findBrowser() {
  for (const p of browserCandidates()) {
    try {
      if (p && existsSync(p)) return p
    } catch {}
  }
  return null
}

function getFreePort() {
  return new Promise((resolve, reject) => {
    const srv = createServer()
    srv.once("error", reject)
    srv.listen(0, "127.0.0.1", () => {
      const { port } = srv.address()
      srv.close(() => resolve(port))
    })
  })
}

function openCdp(wsUrl) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(wsUrl)
    const pending = new Map()
    let seq = 0
    ws.addEventListener("message", (ev) => {
      let msg
      try {
        msg = JSON.parse(typeof ev.data === "string" ? ev.data : String(ev.data))
      } catch {
        return
      }
      if (msg.id && pending.has(msg.id)) {
        const p = pending.get(msg.id)
        pending.delete(msg.id)
        if (msg.error) p.reject(new Error(msg.error.message || "CDP error"))
        else p.resolve(msg.result)
      }
    })
    ws.addEventListener("open", () =>
      resolve({
        send(method, params = {}) {
          return new Promise((res, rej) => {
            const id = ++seq
            pending.set(id, { resolve: res, reject: rej })
            ws.send(JSON.stringify({ id, method, params }))
          })
        },
        close() {
          try {
            ws.close()
          } catch {}
        },
      }),
    )
    ws.addEventListener("error", () => reject(new Error("CDP WebSocket 连接失败")))
  })
}

async function getBrowserPage(port) {
  try {
    const res = await fetch(`http://127.0.0.1:${port}/json/list`, {
      signal: AbortSignal.timeout(2000),
    })
    if (!res.ok) return null
    const list = await res.json()
    if (!Array.isArray(list)) return null
    return (
      list.find((t) => t.type === "page" && String(t.url || "").includes("antdigital")) ||
      list.find((t) => t.type === "page") ||
      null
    )
  } catch {
    return null
  }
}

function dedupeCookies(cookies) {
  // Prefer more specific (host-only / longer domain) cookies when names collide.
  const sorted = [...cookies].sort((a, b) => {
    const da = String(a.domain || "")
    const db = String(b.domain || "")
    const hostA = da.startsWith(".") ? 0 : 1
    const hostB = db.startsWith(".") ? 0 : 1
    if (hostA !== hostB) return hostA - hostB
    return da.length - db.length
  })
  const m = new Map()
  for (const c of sorted) {
    if (c?.name) m.set(c.name, c.value ?? "")
  }
  return [...m].map(([k, v]) => `${k}=${v}`).join("; ")
}

async function readBrowserCookie(cdp) {
  try {
    await cdp.send("Network.enable", {})
  } catch {}
  const r = await cdp.send("Network.getCookies", {
    urls: [`${CONSOLE_BASE}/`, `${CONSOLE_BASE}/console/token-plan`],
  })
  return dedupeCookies(Array.isArray(r?.cookies) ? r.cookies : [])
}

async function startLocalBrowserLogin() {
  const exe = findBrowser()
  if (!exe) {
    throw new Error("未找到 Chrome 或 Edge，可改用「粘贴控制台 Cookie」方式，或设置 MAGPIE_MAAS_BROWSER")
  }
  const profileDir = joinPath(tmpdir(), `magpie-dtmaas-login-${Date.now()}`)
  mkdirSync(profileDir, { recursive: true })
  const port = await getFreePort()
  const args = [
    `--remote-debugging-port=${port}`,
    `--user-data-dir=${profileDir}`,
    "--incognito",
    "--no-first-run",
    "--no-default-browser-check",
    "--window-size=1200,900",
    `${CONSOLE_BASE}/console/token-plan`,
  ]
  const proc = spawn(exe, args, { stdio: "ignore", windowsHide: false })
  proc.on("error", () => {})

  const deadline = Date.now() + 15_000
  while (Date.now() < deadline) {
    if (await getBrowserPage(port)) return { port, proc, profileDir }
    await sleep(300)
  }
  stopLocalBrowserLogin({ proc, profileDir })
  throw new Error("浏览器调试端口未就绪，请改用「粘贴控制台 Cookie」方式")
}

function stopLocalBrowserLogin(state) {
  try {
    state?.proc?.kill()
  } catch {}
  if (state?.profileDir) {
    try {
      rmSync(state.profileDir, { recursive: true, force: true })
    } catch {}
  }
}

async function waitForLocalBrowserLogin(state, { timeoutMs = 300_000, intervalMs = 1500, signal } = {}) {
  const started = Date.now()
  let cdp = null
  try {
    while (Date.now() - started < timeoutMs) {
      if (signal?.aborted) return { ok: false, error: "已取消浏览器登录" }
      try {
        if (!cdp) {
          const page = await getBrowserPage(state.port)
          if (page?.webSocketDebuggerUrl) {
            cdp = await openCdp(page.webSocketDebuggerUrl)
          }
        }
        if (cdp) {
          const ev = await cdp.send("Runtime.evaluate", {
            expression: "(()=>{try{return localStorage.getItem('dtmaas_user_info')}catch(e){return null}})()",
            returnByValue: true,
          })
          const raw = ev?.result?.value
          if (typeof raw === "string" && raw) {
            let info = null
            try {
              info = JSON.parse(raw)
            } catch {}
            const tenantId = String(info?.tenantId || info?.userId || info?.uid || info?.id || "").trim()
            if (tenantId) {
              const cookie = await readBrowserCookie(cdp)
              if (cookie) return { ok: true, tenantId, cookie, userInfo: info }
            }
          }
        }
      } catch {
        try {
          cdp?.close()
        } catch {}
        cdp = null
      }
      await sleep(intervalMs)
    }
    return { ok: false, error: "浏览器登录超时，请重试或改用粘贴 Cookie 方式" }
  } finally {
    try {
      cdp?.close()
    } catch {}
  }
}

// ---------------------------------------------------------------------------
// Magpie plugin export
// ---------------------------------------------------------------------------

export default async function DTMaaSAuthPlugin(input = {}) {
  const magpie = input?.magpie
  const dataDir = resolveDataDir(input?.directory)

  return {
    async config(cfg) {
      cfg.provider ??= {}
      cfg.provider[PROVIDER] ??= {
        name: "蚂蚁数科 DTMaaS",
        npm: SDK,
        api: API_BASE,
        website: CONSOLE_BASE,
        keysUrl: KEYS_URL,
        models: {},
      }
    },

    auth: {
      provider: PROVIDER,
      icon: ICON,
      keysUrl: KEYS_URL,
      maxConcurrency: 4,
      methods: [
        {
          type: "api",
          label: "DTMaaS API Key（仅对话与模型列表）",
          placeholder: "sk-...（maas.antdigital.com 控制台 › API Key）",
        },
        {
          type: "api",
          label: "API Key + 粘贴控制台 Cookie（含剩余积分）",
          prompts: [
            {
              type: "password",
              key: "apiKey",
              message: "DTMaaS API Key（sk-...）",
              placeholder: "sk-...",
              validate: (v) => (String(v || "").trim() ? undefined : "请填写 API Key"),
            },
            {
              type: "text",
              key: "tenantId",
              message: "租户 ID（tenantId，控制台 LocalStorage dtmaas_user_info 或请求 URL /tenants/<id>/ 中可见）",
              placeholder: "例如 2088...",
              validate: (v) => (String(v || "").trim() ? undefined : "请填写租户 ID"),
            },
            {
              type: "password",
              key: "consoleCookie",
              message: "控制台请求头 Cookie 整行（建议用无痕窗口登录获取，勿退出登录）",
              placeholder: "F12 → Network → 任意 /api/v1/ 请求 → Request Headers → Cookie",
              validate: (v) => (String(v || "").trim() ? undefined : "请填写控制台 Cookie"),
            },
          ],
          async authorize(inputs) {
            const apiKey = String(inputs?.apiKey || "").trim()
            const tenantId = String(inputs?.tenantId || "").trim()
            const consoleCookie = String(inputs?.consoleCookie || "")
              .replace(/^cookie:\s*/i, "")
              .trim()
            if (!apiKey || !tenantId || !consoleCookie) {
              return { type: "failed", error: "API Key、租户 ID 和 Cookie 均不能为空" }
            }
            try {
              const overview = await fetchCreditOverview(tenantId, consoleCookie)
              const usage = usageFromOverview(overview, tenantId)
              writeUsageCacheEntry(dataDir, tenantId, usage)
            } catch (err) {
              return { type: "failed", error: `控制台验证失败：${err.message}` }
            }
            return {
              type: "success",
              key: apiKey,
              accountId: tenantId,
              metadata: { tenantId, consoleCookie },
            }
          },
        },
        {
          type: "oauth",
          label: "API Key + 本机无痕浏览器自动登录（含剩余积分）",
          prompts: [
            {
              type: "password",
              key: "apiKey",
              message: "DTMaaS API Key（sk-...，与上面相同）",
              placeholder: "sk-...",
              validate: (v) => (String(v || "").trim() ? undefined : "请填写 API Key"),
            },
          ],
          async authorize(inputs) {
            const apiKey = String(inputs?.apiKey || "").trim()
            if (!apiKey) return { type: "failed", error: "请先填写 DTMaaS API Key" }
            const state = await startLocalBrowserLogin()
            return {
              url: `${CONSOLE_BASE}/console/token-plan`,
              instructions:
                "已弹出独立无痕 Chrome/Edge 窗口（不共用日常浏览器会话）。请在窗口中登录 maas.antdigital.com 控制台，登录成功后插件会自动读取 tenantId 与 Cookie 并关闭窗口。",
              method: "auto",
              async callback(_code, opts = {}) {
                try {
                  const r = await waitForLocalBrowserLogin(state, { signal: opts?.signal })
                  if (!r.ok) return { type: "failed", error: r.error }
                  try {
                    const overview = await fetchCreditOverview(r.tenantId, r.cookie)
                    writeUsageCacheEntry(dataDir, r.tenantId, usageFromOverview(overview, r.tenantId))
                  } catch (err) {
                    return { type: "failed", error: `控制台积分接口验证失败：${err.message}` }
                  }
                  const email = String(r.userInfo?.email || r.userInfo?.userEmail || r.userInfo?.mail || "").trim()
                  return {
                    type: "success",
                    key: apiKey,
                    accountId: r.tenantId,
                    metadata: {
                      tenantId: r.tenantId,
                      consoleCookie: r.cookie,
                      ...(email ? { email } : {}),
                    },
                  }
                } finally {
                  stopLocalBrowserLogin(state)
                }
              },
            }
          },
        },
      ],

      async loader(getAuth) {
        const auth = await getAuth()
        if (auth?.type !== "api" || !auth.key) return {}
        return { baseURL: API_BASE, apiKey: auth.key, fetch: sendChat }
      },

      async usage(getAuth) {
        const auth = await getAuth()
        if (auth?.type !== "api") return { windows: [] }
        const actions = magpie?.cardActions
          ? [
              { id: "calls", label: "调用记录" },
              { id: "plan", label: "Token 套餐" },
            ]
          : undefined

        const md = auth.metadata || {}
        const cookie = String(md.consoleCookie || md.cookie || "").trim()
        const tenantId = String(md.tenantId || "").trim()
        if (!cookie || !tenantId) {
          return {
            plan: "API Key 模式",
            signIn: "kept",
            windows: [],
            error: "未绑定控制台会话：重新选择「含剩余积分」登录方式即可查看 Credits（不影响对话调用）",
            ...(actions ? { actions } : {}),
          }
        }

        const cached = readUsageCacheEntry(dataDir, tenantId)
        if (cached && Date.now() - cached.at < USAGE_CACHE_TTL_MS) {
          return {
            ...cached.data,
            signIn: "kept",
            ...(actions ? { actions } : {}),
          }
        }

        try {
          const overview = await fetchCreditOverview(tenantId, cookie)
          const result = usageFromOverview(overview, tenantId)
          writeUsageCacheEntry(dataDir, tenantId, result)
          return {
            ...result,
            ...(actions ? { actions } : {}),
          }
        } catch (err) {
          const expired = looksLikeConsoleSessionExpired(err)
          const msg = expired
            ? "控制台 Cookie 已失效（对话 API Key 仍有效），请重新绑定控制台会话"
            : `剩余积分读取失败：${err.message}`
          if (cached) {
            return {
              ...cached.data,
              signIn: "kept",
              error: `${msg}（显示的是上次数据）`,
              ...(actions ? { actions } : {}),
            }
          }
          return {
            plan: "DTMaaS Token Plan",
            user: tenantId,
            signIn: "kept",
            windows: [],
            error: msg,
            ...(actions ? { actions } : {}),
          }
        }
      },

      async action(_getAuth, _provider, { id }) {
        if (id === "calls") return { url: `${CONSOLE_BASE}/console/call-log` }
        if (id === "plan") return { url: `${CONSOLE_BASE}/console/token-plan` }
        throw new Error("未知的 DTMaaS 操作")
      },
    },

    provider: {
      id: PROVIDER,
      async models(provider, { auth, signal } = {}) {
        if (auth?.type !== "api" || !auth.key) return provider?.models || {}
        try {
          const [upstream, fullCatalog, freeCatalog] = await Promise.all([
            listUpstreamModels(auth.key, { signal }),
            fetchPublicCatalog({ freeOnly: false, signal }).catch(() => null),
            fetchPublicCatalog({ freeOnly: true, signal }).catch(() => null),
          ])
          if (!upstream.length) return provider?.models || {}
          const prev = provider?.models || {}
          const modelsMap = new Map()
          for (const row of upstream) {
            const id = String(row?.id || "").trim()
            if (!id) continue
            const lower = id.toLowerCase()
            const catalogEntry = fullCatalog?.get(lower) || null
            if (!isChatModel(id, catalogEntry)) continue
            const old = prev[id]
            const isFree = freeCatalog ? freeCatalog.has(lower) : Boolean(old?.free)
            const obj = normalizeModel(row, old, catalogEntry, isFree)
            if (obj) modelsMap.set(id, obj)
          }
          if (!modelsMap.size) return provider?.models || {}
          return orderModelsObject(modelsMap)
        } catch (err) {
          if (err?.signIn === "expired") throw err
          const fallback = Object.assign({}, provider?.models || {})
          fallback[Symbol.for("magpie.fellBack")] = true
          fallback[Symbol.for("magpie.fellBackWhy")] = `DTMaaS 模型列表获取失败：${err.message}`
          return fallback
        }
      },
    },
  }
}

export const _internal = {
  PROVIDER,
  API_BASE,
  OPENAI_MODELS_URL,
  CONSOLE_BASE,
  KEYS_URL,
  PUBLIC_CATALOG_URL,
  toNumber,
  fmtNum,
  unwrapConsole,
  looksLikeConsoleSessionExpired,
  fetchAnthropicModels,
  fetchOpenAIModels,
  listUpstreamModels,
  fetchPublicCatalog,
  isChatModel,
  normalizeModel,
  orderModelsObject,
  completeStream,
  fetchCreditOverview,
  usageFromOverview,
  dedupeCookies,
  readUsageCacheEntry,
  writeUsageCacheEntry,
}
