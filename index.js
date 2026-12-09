
// ai-boat: Upstox Market Data Feed V3 -> Cloudflare Durable Object -> dashboard WebSocket.
// READ-ONLY market data. No order-placement functionality is included.

import { DurableObject } from "cloudflare:workers";
import {
  decodeFeedResponse,
  normalize,
  selfTest,
  INSTRUMENT_KEY_RE,
} from "./proto.js";
import fixtures from "./fixtures.js";

const WORKER_NAME = "ai-boat";
const TOKEN_SECRET_NAME = "AI_BOAT_UPSTOX_ANALYTICS_TOKEN";
const AUTH_URL =
  "https://api.upstox.com/v3/feed/market-data-feed/authorize";

const MODE_RANK = {
  ltpc: 0,
  option_greeks: 1,
  full: 2,
  full_d30: 3,
};

const MAX_CLIENTS = 5;
const MAX_KEYS_PER_CLIENT = 200;
const MAX_HUB_KEYS = 1000;
const MAX_HUB_FULL = 300;
const MAX_D30 = 50;

const encoder = new TextEncoder();
const errMsg = (error) =>
  String((error && error.message) || error).slice(0, 200);

function json(data, status = 200, headers = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: {
      "content-type": "application/json; charset=utf-8",
      "cache-control": "no-store",
      ...headers,
    },
  });
}

function corsHeaders(request, env) {
  const origin = request.headers.get("Origin");
  if (
    origin &&
    typeof env.ALLOWED_ORIGIN === "string" &&
    origin === env.ALLOWED_ORIGIN
  ) {
    return {
      "access-control-allow-origin": origin,
      "access-control-allow-headers": "x-app-key,content-type",
      "access-control-allow-methods": "GET,POST,OPTIONS",
      "access-control-max-age": "86400",
      vary: "Origin",
    };
  }
  return {};
}

// Constant-time comparison without relying on a non-standard Web Crypto method.
function constantTimeEqual(left, right) {
  const a = encoder.encode(String(left));
  const b = encoder.encode(String(right));
  let diff = a.length ^ b.length;
  const length = Math.max(a.length, b.length);
  for (let i = 0; i < length; i++) {
    diff |= (a[i] || 0) ^ (b[i] || 0);
  }
  return diff === 0;
}

function suppliedClientKey(request, url) {
  return request.headers.get("x-app-key") || url.searchParams.get("key") || "";
}

function isAuthorized(request, url, env) {
  const expected = String(env.CLIENT_KEY || "");
  const supplied = suppliedClientKey(request, url);
  return (
    expected.length >= 16 &&
    supplied.length > 0 &&
    constantTimeEqual(supplied, expected)
  );
}

function tokenFromEnv(env) {
  return String(env[TOKEN_SECRET_NAME] || "").trim();
}

export async function upstoxAuthorize(env) {
  const token = tokenFromEnv(env);
  if (!token) {
    return {
      ok: false,
      kind: "config",
      message: `${TOKEN_SECRET_NAME} secret is not set on this Worker`,
    };
  }

  let response;
  try {
    response = await fetch(AUTH_URL, {
      method: "GET",
      headers: {
        Authorization: `Bearer ${token}`,
        Accept: "application/json",
      },
      signal: AbortSignal.timeout(10000),
    });
  } catch (error) {
    return {
      ok: false,
      kind: "net",
      message: `cannot reach Upstox: ${errMsg(error)}`,
    };
  }

  if (response.status === 401 || response.status === 403) {
    return {
      ok: false,
      kind: "auth",
      message: `Upstox rejected the token (HTTP ${response.status}). Check that the Analytics Token is valid and has not expired.`,
    };
  }
  if (response.status === 429) {
    return {
      ok: false,
      kind: "rate",
      message: "Upstox rate limit reached (HTTP 429)",
    };
  }
  if (!response.ok) {
    return {
      ok: false,
      kind: "net",
      message: `Upstox authorize failed (HTTP ${response.status})`,
    };
  }

  let payload;
  try {
    payload = await response.json();
  } catch {
    return {
      ok: false,
      kind: "net",
      message: "Upstox authorize response was not valid JSON",
    };
  }

  const uri = payload?.data?.authorized_redirect_uri;
  let parsed;
  try {
    parsed = new URL(uri);
  } catch {
    parsed = null;
  }

  if (
    payload?.status !== "success" ||
    typeof uri !== "string" ||
    parsed?.protocol !== "wss:" ||
    !parsed.hostname.endsWith("upstox.com")
  ) {
    return {
      ok: false,
      kind: "net",
      message: "authorize response did not contain a valid Upstox WebSocket URL",
    };
  }

  // The one-time URL is deliberately never returned to the browser or logs.
  return { ok: true, uri };
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname;
    const headers = corsHeaders(request, env);

    try {
      if (request.method === "OPTIONS") {
        return new Response(null, { status: 204, headers });
      }

      if (path === "/health") {
        return json(
          {
            ok: true,
            worker: WORKER_NAME,
            time: new Date().toISOString(),
            dataMode: "read-only",
          },
          200,
          headers,
        );
      }

      if (path === "/test") {
        return new Response(TEST_PAGE, {
          headers: {
            "content-type": "text/html; charset=utf-8",
            "cache-control": "no-store",
            "content-security-policy":
              "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; connect-src 'self' wss:",
          },
        });
      }

      if (!String(env.CLIENT_KEY || "") || String(env.CLIENT_KEY).length < 16) {
        return json(
          {
            error:
              "CLIENT_KEY secret is missing or shorter than 16 characters. Protected routes are disabled.",
          },
          503,
          headers,
        );
      }

      if (!isAuthorized(request, url, env)) {
        return json({ error: "unauthorized" }, 401, headers);
      }

      const hub = env.FEED_HUB.getByName("main");

      if (path === "/ws") {
        if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
          return new Response("expected websocket upgrade", {
            status: 426,
            headers,
          });
        }
              if (path === "/ws") {
        if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
          return new Response("expected websocket upgrade", {
            status: 426,
            headers,
          });
        }

        const origin = request.headers.get("Origin");
        if (
          origin &&
          origin !== url.origin &&
          origin !== env.ALLOWED_ORIGIN
        ) {
          return new Response("origin not allowed", { status: 403, headers });
        }

        return hub.fetch(
          new Request("https://feed-hub.internal/ws", {
            headers: { Upgrade: "websocket" },
          }),
        );
      }

      if (path === "/api/secret-check") {
        return json(
          {
            upstoxAnalyticsTokenPresent: Boolean(tokenFromEnv(env)),
            clientKeyPresent: true,
            allowedOriginSet: Boolean(env.ALLOWED_ORIGIN),
          },
          200,
          headers,
        );
      }

      if (path === "/api/status") {
        return hub.fetch("https://feed-hub.internal/status");
      }

      if (path === "/api/test/authorize") {
        const result = await upstoxAuthorize(env);
        return json(
          {
            ok: result.ok,
            kind: result.kind || null,
            message: result.ok
              ? "Upstox accepted the Analytics Token. The one-time WebSocket URL was received but not exposed."
              : result.message,
          },
          result.ok ? 200 : 502,
          headers,
        );
      }

      if (path === "/api/test/connect" && request.method === "POST") {
        return hub.fetch(
          new Request("https://feed-hub.internal/connect", {
            method: "POST",
          }),
        );
      }

      if (path === "/api/test/reconnect" && request.method === "POST") {
        return hub.fetch(
          new Request("https://feed-hub.internal/reconnect", {
            method: "POST",
          }),
        );
      }

      if (path === "/api/test/decode") {
        const results = selfTest(fixtures);
        return json(
          {
            pass: results.every((item) => item.pass),
            results,
          },
          200,
          headers,
        );
      }

      return json({ error: "not found" }, 404, headers);
    } catch (error) {
      return json(
        { error: `internal error: ${errMsg(error)}` },
        500,
        headers,
      );
    }
  },
};

export class FeedHub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx = ctx;
    this.env = env;

    this.upstream = null;
    this.state = "DISCONNECTED";
    this.lastError = null;
    this.attempt = 0;
    this.nextRetryAt = 0;
    this.lastMessageAt = 0;
    this.idleSince = 0;

    this.connecting = null;
    this.upstreamKeys = new Map();
    this.segments = {};
    this.intentionalClose = new WeakSet();

    this.stats = {
      frames: 0,
      ticks: 0,
      dropped: 0,
      decodeErrors: 0,
      consecutiveDecodeErrors: 0,
    };
  }

  status() {
    const now = Date.now();
    return {
      state: this.state,
      live: this.state === "LIVE",
      clients: this.ctx.getWebSockets().length,
      upstreamKeys: this.upstreamKeys.size,
      segments: this.segments,
      lastMessageAgeMs: this.lastMessageAt
        ? now - this.lastMessageAt
        : null,
      reconnectAttempts: this.attempt,
      nextRetryInMs:
        this.nextRetryAt > now ? this.nextRetryAt - now : 0,
      lastError: this.lastError,
      stats: this.stats,
      note:
        "LIVE means a real Upstox frame was decoded recently. It does not mean the market is open; check market segment status.",
    };
  }

  setState(nextState) {
    if (this.state !== nextState) {
      this.state = nextState;
      this.broadcast({ type: "status", status: this.status() });
    }
  }

  async fetch(request) {
    const path = new URL(request.url).pathname;

    if (path === "/ws") return this.acceptClient();
    if (path === "/status") return json(this.status());

    if (path === "/connect") {
      if (!this.upstream && !this.connecting) {
        this.nextRetryAt = 0;
        await this.connect();
      }
      await this.waitFor(
        (state) =>
          state === "LIVE" ||
          state === "AUTH_FAILED" ||
          state === "DISCONNECTED",
        12000,
      );
      this.touchIdle();
      return json(this.status());
    }

    if (path === "/reconnect") {
      const attemptsBefore = this.attempt;
      this.restart("manual reconnect test");
      await this.waitFor(
        (state) => state === "LIVE" || state === "AUTH_FAILED",
        15000,
      );
      this.touchIdle();
      return json({
        reconnected: this.state === "LIVE",
        attemptsBefore,
        status: this.status(),
      });
    }

    return json({ error: "not found" }, 404);
  }

  async waitFor(predicate, milliseconds) {
    const end = Date.now() + milliseconds;
    while (Date.now() < end) {
      await new Promise((resolve) => setTimeout(resolve, 250));
      if (predicate(this.state) && this.state !== "CONNECTING") return;
    }
  }

  touchIdle() {
    if (!this.ctx.getWebSockets().length && !this.idleSince) {
      this.idleSince = Date.now();
    }
    this.armAlarm();
  }

  acceptClient() {
    if (this.ctx.getWebSockets().length >= MAX_CLIENTS) {
      return new Response("too many clients", { status: 503 });
    }

    const pair = new WebSocketPair();
    const client = pair[0];
    const server = pair[1];

    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ keys: {} });

    this.idleSince = 0;
    this.ensureUpstream();
    this.armAlarm();

    try {
      server.send(JSON.stringify({ type: "hello", status: this.status() }));
    } catch {
      // The client may have disconnected immediately.
    }

    return new Response(null, { status: 101, webSocket: client });
          }    }

    const sendBatches = (method, mode, keys) => {
      for (let index = 0; index < keys.length; index += 100) {
        const batch = keys.slice(index, index + 100);
        const payload = {
          guid: crypto.randomUUID().replaceAll("-", "").slice(0, 20),
          method,
          data: mode
            ? { mode, instrumentKeys: batch }
            : { instrumentKeys: batch },
        };

        if (this.sendUpstream(payload)) {
          for (const key of batch) {
            if (method === "unsub") this.upstreamKeys.delete(key);
            else this.upstreamKeys.set(key, mode);
          }
        }
      }
    };

    if (remove.length) sendBatches("unsub", null, remove);
    for (const [mode, keys] of Object.entries(add)) {
      sendBatches("sub", mode, keys);
    }
    for (const [mode, keys] of Object.entries(change)) {
      sendBatches("change_mode", mode, keys);
    }
  }

  ensureUpstream() {
    if (
      !this.upstream &&
      !this.connecting &&
      Date.now() >= this.nextRetryAt
    ) {
      this.connect();
    }
  }

  connect() {
    if (!this.connecting) {
      this.connecting = this.doConnect().finally(() => {
        this.connecting = null;
        this.armAlarm();
      });
    }
    return this.connecting;
  }

  async doConnect() {
    this.setState("CONNECTING");

    const authorization = await upstoxAuthorize(this.env);
    if (!authorization.ok) {
      this.fail(authorization.kind, authorization.message);
      return;
    }

    try {
      // Cloudflare Workers supports outbound WebSocket upgrade via fetch().
      const response = await fetch(authorization.uri, {
        headers: { Upgrade: "websocket" },
      });

      const socket = response.webSocket;
      if (!socket) {
        throw new Error(
          `Upstox WebSocket upgrade failed (HTTP ${response.status})`,
        );
      }

      socket.accept();
      socket.binaryType = "arraybuffer";

      this.upstream = socket;
      this.upstreamKeys.clear();
      this.lastMessageAt = 0;
      this.stats.consecutiveDecodeErrors = 0;
      this.lastError = null;

      socket.addEventListener("message", (event) => {
        this.onUpstreamMessage(event.data);
      });

      socket.addEventListener("close", (event) => {
        if (this.upstream !== socket) return;

        this.upstream = null;
        this.upstreamKeys.clear();

        const message = this.intentionalClose.has(socket)
          ? null
          : `Upstox socket closed (code ${event.code})`;

        this.fail("net", message);
      });

      socket.addEventListener("error", () => {
        this.lastError = "Upstox WebSocket socket error";
      });

      this.setState("CONNECTED");
      this.syncUpstream();
    } catch (error) {
      this.fail("net", `upstream connect failed: ${errMsg(error)}`);
    }
  }

  fail(kind, message) {
    if (message) this.lastError = message;

    this.upstream = null;
    this.setState(kind === "auth" ? "AUTH_FAILED" : "DISCONNECTED");

    this.attempt += 1;
    let delay = Math.min(300000, 2000 * 2 ** Math.min(this.attempt, 8));

    if (kind === "auth" || kind === "config") {
      delay = 600000;
    } else if (kind === "rate") {
      delay = Math.max(delay, 60000);
    }

    const jitter = 0.85 + Math.random() * 0.3;
    this.nextRetryAt = Date.now() + delay * jitter;
    this.armAlarm();
  }

  closeUpstream(reason) {
    const socket = this.upstream;
    this.upstream = null;
    this.upstreamKeys.clear();

    if (socket) {
      this.intentionalClose.add(socket);
      try {
        socket.close(1000, reason);
      } catch {
        // Ignore an already-closed socket.
      }
    }
  }

  restart(reason) {
    this.closeUpstream(reason);
    this.nextRetryAt = 0;
    this.setState("DISCONNECTED");
    return this.connect();
  }

  onUpstreamMessage(data) {
    if (typeof data === "string") {
      this.lastError = "unexpected text frame from Upstox";
      return;
    }

    let bytes;
    if (data instanceof ArrayBuffer) {
      bytes = new Uint8Array(data);
    } else if (ArrayBuffer.isView(data)) {
      bytes = new Uint8Array(data.buffer, data.byteOffset, data.byteLength);
    } else {
      this.stats.decodeErrors += 1;
      this.stats.consecutiveDecodeErrors += 1;
      this.lastError = "unsupported Upstox frame type";
      return;
    }

    let decoded;
    try {
      decoded = decodeFeedResponse(bytes);
    } catch (error) {
      this.stats.decodeErrors += 1;
      this.stats.consecutiveDecodeErrors += 1;
      this.lastError = `decode error: ${errMsg(error)}`;

      if (this.stats.consecutiveDecodeErrors >= 10) {
        this.restart("too many consecutive Protobuf decode errors");
      }
      return;
    }

    this.stats.consecutiveDecodeErrors = 0;
    this.stats.frames += 1;
    this.lastMessageAt = Date.now();

    if (this.state !== "LIVE") {
      this.attempt = 0;
      this.setState("LIVE");
    }

    const normalized = normalize(decoded);
    this.stats.dropped += normalized.dropped;

    if (normalized.type === "market_info") {
      this.segments = normalized.segments;
      this.broadcast({
        type: "market_info",
        ts: normalized.ts,
        segments: normalized.segments,
        source: "UPSTOX_V3",
      });
      return;
    }

    if (!normalized.count) return;

    this.stats.ticks += normalized.count;

    for (const [webSocket, keys] of this.clientKeys()) {
      const clientData = {};
      for (const key of Object.keys(normalized.ticks)) {
        if (Object.hasOwn(keys, key)) {
          clientData[key] = normalized.ticks[key];
        }
      }

      if (Object.keys(clientData).length) {
        this.reply(webSocket, {
          type: "tick",
          source: "UPSTOX_V3",
          ts: normalized.ts,
          receivedAt: Date.now(),
          data: clientData,
        });
      }
    }
          }
  broadcast(payload) {
    const serialized = JSON.stringify(payload);
    for (const webSocket of this.ctx.getWebSockets()) {
      try {
        webSocket.send(serialized);
      } catch {
        // Ignore clients that have already closed.
      }
    }
  }

  armAlarm() {
    const hasClients = this.ctx.getWebSockets().length > 0;
    if (
      hasClients ||
      this.upstream ||
      this.connecting ||
      this.nextRetryAt > Date.now()
    ) {
      this.ctx.storage.setAlarm(Date.now() + 20000).catch(() => {});
    }
  }

  async alarm() {
    const now = Date.now();
    const clients = this.ctx.getWebSockets().length;

    if (!clients) {
      if (!this.idleSince) this.idleSince = now;

      if (now - this.idleSince > 60000) {
        this.closeUpstream("no dashboard clients");
        this.setState("DISCONNECTED");
        this.attempt = 0;
        this.nextRetryAt = 0;
        return;
      }
    } else {
      this.idleSince = 0;
    }

    if (
      this.upstream &&
      this.lastMessageAt &&
      now - this.lastMessageAt > 180000
    ) {
      this.restart("no Upstox data received for 180 seconds");
    } else if (
      this.state === "LIVE" &&
      this.lastMessageAt &&
      now - this.lastMessageAt > 60000
    ) {
      this.setState("STALE");
    } else if (
      this.state === "STALE" &&
      this.lastMessageAt &&
      now - this.lastMessageAt <= 60000
    ) {
      this.setState("LIVE");
    }

    if (!this.upstream && clients && now >= this.nextRetryAt) {
      this.connect();
    }

    if (clients) {
      this.broadcast({ type: "status", status: this.status() });
    }

    this.armAlarm();
  }
}

const TEST_PAGE = `<!doctype html>
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>ai-boat tests</title>
<style>
body{font:15px system-ui;margin:12px;background:#0c1118;color:#e6edf5}
button,input{font:inherit;padding:10px;margin:3px 0;width:100%;border-radius:8px;border:1px solid #333;background:#141b26;color:#e6edf5}
pre{white-space:pre-wrap;font-size:12px;background:#141b26;padding:8px;border-radius:8px}
</style>
<h3>ai-boat Worker tests</h3>
<input id="key" type="password" placeholder="App key (CLIENT_KEY)">
<div id="buttons"></div>
<pre id="output">Enter the CLIENT_KEY, then tap a test. Secret values are never displayed.</pre>
<script>
const $ = (selector) => document.querySelector(selector);
const output = $("#output");

function log(name, ok, detail) {
  output.textContent =
    (ok ? "PASS " : "FAIL ") + name + "\\n" +
    (detail === undefined ? "" :
      typeof detail === "string" ? detail : JSON.stringify(detail, null, 2)) +
    "\\n\\n" + output.textContent;
}

const headers = () => ({ "x-app-key": $("#key").value });

async function api(path, method = "GET") {
  const response = await fetch(path, { method, headers: headers() });
  return [response.status, await response.json().catch(() => ({}))];
}

function openSocket() {
  return new Promise((resolve, reject) => {
    const socketUrl =
      (location.protocol === "https:" ? "wss://" : "ws://") +
      location.host + "/ws?key=" + encodeURIComponent($("#key").value);

    const socket = new WebSocket(socketUrl);
    const queue = [];
    const waiters = [];

    socket.onmessage = (event) => {
      let message;
      try { message = JSON.parse(event.data); }
      catch { return; }

      const index = waiters.findIndex((item) => item.test(message));
      if (index >= 0) waiters.splice(index, 1)[0].resolve(message);
      else queue.push(message);
    };

    socket.next = (test, timeout = 20000) =>
      new Promise((res, rej) => {
        const index = queue.findIndex(test);
        if (index >= 0) return res(queue.splice(index, 1)[0]);

        const timer = setTimeout(() => rej(new Error("timeout")), timeout);
        waiters.push({
          test,
          resolve: (message) => { clearTimeout(timer); res(message); },
        });
      });

    socket.onopen = () => resolve(socket);
    socket.onerror = () => reject(new Error("WebSocket failed; check key and allowed origin"));
  });
}

const tests = {
  "1 Health": async () => {
    const [status, data] = await api("/health");
    return [status === 200 && data.ok === true, data];
  },

  "2 Secret present?": async () => {
    const [status, data] = await api("/api/secret-check");
    return [status === 200 && data.upstoxAnalyticsTokenPresent === true, data];
  },

  "3 Upstox authorize": async () => {
    const [status, data] = await api("/api/test/authorize");
    return [status === 200 && data.ok === true, data];
  },

  "4 Upstox WebSocket connect": async () => {
    const [status, data] = await api("/api/test/connect", "POST");
    return [status === 200 && data.state === "LIVE", data];
  },

  "5 Dashboard WebSocket client": async () => {
    const socket = await openSocket();
    await socket.next((message) => message.type === "hello");
    socket.send(JSON.stringify({ op: "ping" }));
    const pong = await socket.next((message) => message.type === "pong", 5000);
    socket.close();
    return [true, pong];
  },

  "6 Subscribe / unsubscribe": async () => {
    const socket = await openSocket();
    await socket.next((message) => message.type === "hello");

    socket.send(JSON.stringify({
      op: "subscribe",
      instrumentKeys: ["NSE_INDEX|Nifty 50"],
      mode: "ltpc",
    }));

    const subscribed = await socket.next(
      (message) => message.type === "subscribed", 8000
    );

    let firstTick = null;
    try {
      firstTick = await socket.next(
        (message) => message.type === "tick", 20000
      );
    } catch {}

    socket.send(JSON.stringify({
      op: "unsubscribe",
      instrumentKeys: ["NSE_INDEX|Nifty 50"],
    }));

    const unsubscribed = await socket.next(
      (message) => message.type === "unsubscribed", 8000
    );

    socket.close();

    return [
      subscribed.accepted.length === 1 &&
      unsubscribed.accepted.length === 1 &&
      firstTick !== null,
      { subscribed, firstTick, unsubscribed },
    ];
  },

  "7 Protobuf decode": async () => {
    const [status, data] = await api("/api/test/decode");
    return [status === 200 && data.pass === true, data.results];
  },

  "8 Reconnect": async () => {
    const [status, data] = await api("/api/test/reconnect", "POST");
    return [status === 200 && data.reconnected === true, data];
  },

  "9 Status": async () => {
    const [status, data] = await api("/api/status");
    return [status === 200, data];
  },
};

for (const [name, run] of Object.entries(tests)) {
  const button = document.createElement("button");
    button.textContent = name;
  button.onclick = async () => {
    button.disabled = true;
    try {
      const [passed, detail] = await run();
      log(name, passed, detail);
    } catch (error) {
      log(name, false, String(error.message || error));
    } finally {
      button.disabled = false;
    }
  };
  $("#buttons").append(button);
}
</script>`;
