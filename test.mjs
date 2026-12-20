import assert from "node:assert/strict"
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import test from "node:test"
import DTMaaSAuthPlugin, { _internal } from "./index.mjs"

function jsonResponse(body, status = 200, headers = {}) {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json", ...headers },
  })
}

test("fetchAnthropicModels paginates with limit=100 and stops cleanly", async () => {
  const seen = []
  const fetchImpl = async (url) => {
    seen.push(url)
    if (!url.includes("after_id=")) {
      return jsonResponse({
        data: [{ id: "ling-3.2-air", display_name: "Ling 3.2 Air", max_input_tokens: 256000, max_tokens: 32000 }],
        has_more: true,
        last_id: "cursor-1",
      })
    }
    return jsonResponse({
      data: [{ id: "deepseek-v4.1-flash-1214", display_name: "DeepSeek V4.1 Flash", max_input_tokens: 1000000, max_tokens: 384000 }],
      has_more: false,
    })
  }
  const rows = await _internal.fetchAnthropicModels("sk-test", { fetchImpl })
  assert.equal(rows.length, 2)
  assert.match(seen[0], /limit=100/)
  assert.match(seen[1], /after_id=cursor-1/)
})

test("listUpstreamModels falls back to compatible-mode when /v1/models fails", async () => {
  const fetchImpl = async (url) => {
    if (url.includes("/compatible-mode/")) {
      return jsonResponse({ data: [{ id: "qwen3-coder-flash", max_input_tokens: 128000 }] })
    }
    return new Response("boom", { status: 500 })
  }
  const rows = await _internal.listUpstreamModels("sk-test", { fetchImpl })
  assert.equal(rows.length, 1)
  assert.equal(rows[0].id, "qwen3-coder-flash")
})

test("listUpstreamModels propagates 401 with signIn=expired without silent fallback", async () => {
  let calls = 0
  const fetchImpl = async () => {
    calls++
    return jsonResponse({ error: { message: "invalid api key" } }, 401)
  }
  await assert.rejects(
    () => _internal.listUpstreamModels("sk-bad", { fetchImpl }),
    (err) => err.signIn === "expired",
  )
  assert.equal(calls, 1)
})

test("isChatModel filters non-chat modalities using catalog and name fallback", () => {
  assert.equal(_internal.isChatModel("deepseek-v4.1-flash-1214", { type: "TEXT_GENERATE" }), true)
  assert.equal(
    _internal.isChatModel("deepseek-v4.1-flash-1214", {
      type: "TEXT_GENERATE",
      modelProtocolCompatibility: {
        "System One": false,
        google_gemini: false,
        anthropic_message: false,
        openai_responses: false,
        openai_chat_completions: false,
      },
    }),
    true,
  )
  assert.equal(
    _internal.isChatModel("minimax-m4", {
      type: "TEXT_GENERATE",
      modelProtocolCompatibility: { openai_chat_completions: false },
    }),
    true,
  )
  assert.equal(
    _internal.isChatModel("some-anthropic-only-model", {
      type: "TEXT_GENERATE",
      modelProtocolCompatibility: {
        anthropic_message: true,
        openai_chat_completions: false,
      },
    }),
    false,
  )
  assert.equal(_internal.isChatModel("magi-2", { type: "VIDEO_GENERATE" }), false)
  assert.equal(_internal.isChatModel("lingdt-decision-fast-1.0", { modelProtocolCompatibility: { "System One": true, openai_chat_completions: false } }), false)
  assert.equal(_internal.isChatModel("lingsante-medguard-4b", null), false)
  assert.equal(_internal.isChatModel("qwen3-coder-flash", null), true)
})

test("normalizeModel marks free tags, vision and reasoning capabilities", () => {
  const model = _internal.normalizeModel(
    { id: "lingsante-3.1-air-vl", display_name: "LingSante-3.1-air-VL", max_input_tokens: 256000, max_tokens: 32000 },
    undefined,
    { typeList: ["VISUAL_UNDERSTANDING", "TEXT_GENERATE"] },
    true,
  )
  assert.equal(model.free, true)
  assert.equal(model.tag, "限时免费")
  assert.equal(model.capabilities.input.image, true)
  assert.equal(model.capabilities.attachment, true)
  assert.equal(model.capabilities.toolcall, true)
  assert.equal(model.limit.context, 256000)
})

test("completeStream appends [DONE] only when Ling stream ends cleanly without it", async () => {
  const enc = new TextEncoder()
  const raw = new ReadableStream({
    start(controller) {
      controller.enqueue(enc.encode('data: {"choices":[{"index":0,"delta":{"content":"hi"}}]}\n\n'))
      controller.enqueue(enc.encode('data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'))
      controller.close()
    },
  })
  const res = _internal.completeStream(new Response(raw, { headers: { "content-type": "text/event-stream" } }))
  const text = await res.text()
  assert.match(text, /data: \[DONE\]/)
})

test("completeStream does not duplicate [DONE] when already present", async () => {
  const enc = new TextEncoder()
  const raw = new ReadableStream({
    start(controller) {
      controller.enqueue(enc.encode('data: {"choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}\n\n'))
      controller.enqueue(enc.encode("data: [DONE]\n\n"))
      controller.close()
    },
  })
  const res = _internal.completeStream(new Response(raw, { headers: { "content-type": "text/event-stream" } }))
  const text = await res.text()
  const count = (text.match(/data: \[DONE\]/g) || []).length
  assert.equal(count, 1)
})

test("usageFromOverview maps Credits balance, monthly spend, and packages accurately", () => {
  const u = _internal.usageFromOverview(
    {
      totalCredit: 10000,
      totalRemainingCredit: 8999.9913,
      monthlyConsumedCredit: 0.0087,
      activePackages: [
        {
          packageDisplayName: "新人体验包",
          totalCredit: 2000,
          remainingCredit: 1999.9913,
          expireTime: "2027-01-15 00:00:00",
        },
      ],
    },
    "2088123456",
  )
  assert.equal(u.user, "2088123456")
  assert.equal(u.signIn, "kept")
  assert.equal(u.windows[0].name, "Credits")
  assert.equal(u.windows[0].balance, 8999.9913)
  assert.equal(u.windows[0].balanceText, "8,999.99")
  assert.equal(u.windows[1].aside, true)
  assert.equal(u.windows[1].display, "0.01 credits")
  assert.equal(u.windows[2].display, "1,999.99 / 2,000 credits")
  assert.equal(u.windows[2].resetsAt, "2027-01-15 00:00:00")
})

test("usage disk cache falls back gracefully on 403 without marking API key expired", async () => {
  const dir = mkdtempSync(join(tmpdir(), "dtmaas-test-"))
  const origFetch = globalThis.fetch
  try {
    const cachedUsage = _internal.usageFromOverview({ totalCredit: 3000, totalRemainingCredit: 2500 }, "t1")
    _internal.writeUsageCacheEntry(dir, "t1", cachedUsage)
    // Backdate cache (>60s) so usage() actually hits fetch and triggers stale fallback on 403.
    const cacheFile = join(dir, "dtmaas-usage-cache.json")
    const rawStore = JSON.parse(readFileSync(cacheFile, "utf8"))
    rawStore.t1.at = Date.now() - 120_000
    writeFileSync(cacheFile, JSON.stringify(rawStore), "utf8")

    globalThis.fetch = async () => new Response("Forbidden", { status: 403 })
    const plugin = await DTMaaSAuthPlugin({ directory: dir, magpie: { cardActions: true } })
    const usage = await plugin.auth.usage(async () => ({
      type: "api",
      key: "sk-test",
      metadata: { tenantId: "t1", consoleCookie: "sid=abc" },
    }))
    assert.equal(usage.signIn, "kept")
    assert.equal(usage.windows[0].balance, 2500)
    assert.match(usage.error, /显示的是上次数据/)
    assert.equal(usage.actions.length, 2)
  } finally {
    globalThis.fetch = origFetch
    rmSync(dir, { recursive: true, force: true })
  }
})

test("dedupeCookies keeps host-only cookie over parent domain cookie", () => {
  const header = _internal.dedupeCookies([
    { name: "sid", value: "parent", domain: ".antdigital.com" },
    { name: "sid", value: "exact", domain: "maas.antdigital.com" },
    { name: "csrf", value: "xyz", domain: ".antdigital.com" },
  ])
  assert.match(header, /sid=exact/)
  assert.match(header, /csrf=xyz/)
})
