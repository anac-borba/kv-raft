/*
 * SDK do monitor de erros. Inclua no seu site:
 *   <script src="https://SEU-MONITOR/sdk.js"></script>
 *   <script>Monitor.init({ endpoint: "https://SEU-MONITOR/api/CHAVE/events", release: "1.0.0" })</script>
 * Com private: true, vai só o tipo do erro, a mensagem sem os trechos entre aspas e o ponto do código.
 * Com speed: true, mede a velocidade da página e envia só os números, uma vez por visita.
 * Captura erros não tratados, promessas rejeitadas e o que você enviar com Monitor.capture(erro).
 */
(function (global) {
  "use strict";
  var cfg = null, crumbs = [], sent = 0, lastKey = "", lastAt = 0, MAX_PER_PAGE = 30;

  function crumb(kind, text) {
    crumbs.push({ ts: Date.now(), kind: kind, text: String(text).slice(0, 200) });
    if (crumbs.length > 20) crumbs.shift();
  }

  function visitor() {
    if (cfg && cfg.private) return undefined;
    if (cfg && cfg.user) return cfg.user;
    try {
      var id = localStorage.getItem("monitor_uid");
      if (!id) { id = Math.random().toString(36).slice(2) + Date.now().toString(36); localStorage.setItem("monitor_uid", id); }
      return id;
    } catch (e) { return undefined; }
  }

  function cleanMessage(text) {
    var line = String(text).split("\n")[0], kept = line.match(/\((?:reading|setting) '[\w$]{1,40}'\)/);
    if (kept) line = line.replace(kept[0], "\u0000");
    line = line.replace(/https?:\/\/\S+/g, "[url]").replace(/"[^]*"/g, "[…]").replace(/“[^]*”/g, "[…]").replace(/`[^]*`/g, "[…]").replace(/'[^]*'/g, "[…]");
    return (kept ? line.replace("\u0000", kept[0]) : line).slice(0, 200);
  }

  function onlyTechnical(p) {
    return { type: p.type, message: cleanMessage(p.message), url: location.origin + location.pathname, release: p.release,
      stack: String(p.stack || "").split("\n").filter(function (l) { return /^\s*at .*:\d+:\d+\)?$|^[^\s"']*@\S+:\d+:\d+$/.test(l); }).join("\n") };
  }

  function send(payload) {
    if (/^ResizeObserver loop/.test(payload.message)) return;
    if (cfg && cfg.private) payload = onlyTechnical(payload);
    if (!cfg || sent >= MAX_PER_PAGE || Math.random() > cfg.sampleRate) return;
    var key = payload.type + payload.message + (payload.stack || "").slice(0, 300);
    if (key === lastKey && Date.now() - lastAt < 5000) return;
    lastKey = key; lastAt = Date.now(); sent++;
    var body = JSON.stringify(payload);
    var blob = new Blob([body], { type: "text/plain" });
    if (!(navigator.sendBeacon && navigator.sendBeacon(cfg.endpoint, blob))) {
      fetch(cfg.endpoint, { method: "POST", body: body, keepalive: true, headers: { "Content-Type": "text/plain" } }).catch(function () {});
    }
  }

  function capture(err, tags) {
    var e = err instanceof Error ? err : new Error(cfg && cfg.private ? "valor que não é um erro (" + typeof err + ")" : typeof err === "string" ? err : safe(err));
    send({ type: e.name || "Error", message: String(e.message || e), stack: e.stack || "", url: location.href,
      release: cfg && cfg.release, user: visitor(), breadcrumbs: crumbs.slice(), tags: tags || {} });
  }

  function safe(v) { try { return JSON.stringify(v); } catch (e) { return String(v); } }

  function describe(el) {
    if (!el || !el.tagName) return "";
    var s = el.tagName.toLowerCase() + (el.id ? "#" + el.id : "");
    var button = /^(button|submit|reset)$/.test(el.type || "");
    var text = (el.innerText || button && el.value || el.getAttribute("aria-label") || "").trim().slice(0, 40);
    return s + (text ? " “" + text + "”" : "");
  }

  function watch(type, each) {
    try { new PerformanceObserver(function (l) { l.getEntries().forEach(each); }).observe({ type: type, buffered: true, durationThreshold: 40 }); } catch (e) {}
  }

  function speed() {
    if (!global.PerformanceObserver) return;
    var lcp, cls = 0, part = 0, first = 0, last = 0, slow = {}, done = false, nav = performance.getEntriesByType("navigation")[0];
    watch("largest-contentful-paint", function (e) { lcp = e.startTime; });
    watch("layout-shift", function (e) {
      if (e.hadRecentInput) return;
      if (part && e.startTime - last < 1000 && e.startTime - first < 5000) part += e.value; else { part = e.value; first = e.startTime; }
      last = e.startTime; cls = Math.max(cls, part);
    });
    watch("event", function (e) { if (e.interactionId) slow[e.interactionId] = Math.max(slow[e.interactionId] || 0, e.duration); });
    function finish() {
      if (done || document.visibilityState !== "hidden" || lcp === undefined) return;
      done = true;
      var all = Object.keys(slow).map(function (k) { return slow[k]; }).sort(function (a, b) { return b - a; });
      var body = { kind: "velocidade", lcp: Math.round(lcp), cls: Math.round(cls * 1000) / 1000 };
      if (nav && nav.responseStart > 0) body.ttfb = Math.round(nav.responseStart);
      if (all.length) body.inp = all[Math.min(all.length - 1, Math.floor(all.length / 50))];
      navigator.sendBeacon && navigator.sendBeacon(cfg.endpoint, new Blob([JSON.stringify(body)], { type: "text/plain" }));
    }
    document.addEventListener("visibilitychange", finish, true);
  }

  function init(options) {
    if (cfg) return;
    cfg = { endpoint: options.endpoint, release: options.release, user: options.user, sampleRate: options.sampleRate == null ? 1 : options.sampleRate, private: options.private === true };
    global.addEventListener("error", function (ev) {
      if (ev.error) capture(ev.error);
      else if (ev.message) send({ type: "Error", message: ev.message, stack: ev.filename ? "at (" + ev.filename + ":" + ev.lineno + ":" + ev.colno + ")" : "",
        url: location.href, release: cfg.release, user: visitor(), breadcrumbs: crumbs.slice() });
    });
    global.addEventListener("unhandledrejection", function (ev) {
      var r = ev.reason;
      if (r instanceof Error) { var e = new Error(r.message); e.name = "UnhandledRejection"; e.stack = r.stack; capture(e); }
      else if (cfg.private) capture(r);
      else capture(Object.assign(new Error(typeof r === "string" ? r : safe(r)), { name: "UnhandledRejection" }));
    });
    if (options.speed === true) speed();
    if (cfg.private) return;
    document.addEventListener("click", function (ev) { var t = ev.target && ev.target.closest && ev.target.closest("button,a,[role=button],input"); if (t) crumb("clique", describe(t)); }, true);
    var push = history.pushState;
    history.pushState = function () { var r = push.apply(this, arguments); crumb("navegação", location.pathname); return r; };
    global.addEventListener("popstate", function () { crumb("navegação", location.pathname); });
    if (global.fetch) {
      var f = global.fetch;
      global.fetch = function (input, init) {
        var u = typeof input === "string" ? input : input && input.url;
        if (u && String(u).indexOf(cfg.endpoint) === 0) return f.apply(this, arguments);
        return f.apply(this, arguments).then(function (res) { if (res.status >= 400) crumb("rede", (init && init.method || "GET") + " " + u + " → " + res.status); return res; },
          function (err) { crumb("rede", "falhou: " + u); throw err; });
      };
    }
    var ce = console.error;
    console.error = function () { crumb("console", Array.prototype.map.call(arguments, function (a) { return a instanceof Error ? a.message : typeof a === "string" ? a : safe(a); }).join(" ")); return ce.apply(console, arguments); };
    crumb("navegação", location.pathname);
  }

  global.Monitor = { init: init, capture: capture, breadcrumb: crumb, setUser: function (id) { if (cfg) cfg.user = id; } };
})(typeof window !== "undefined" ? window : globalThis);
if (location.hostname === "anac-borba.github.io") {
  Monitor.init({ endpoint: "https://81a0hhino9.execute-api.us-east-2.amazonaws.com/api/kv-raft-demo/events", private: true, speed: true });
}
