"use strict";

// Dashboard freshness rules, kept free of DOM access so they can be tested under node.
(function (root) {
  const STALE_AFTER_MS = 20000;
  const DISCONNECTED_AFTER_MS = 20000;

  // A snapshot is confirmed by a pushed snapshot, a stream heartbeat (the hub pushes every change,
  // so a live heartbeat means the last push is current), a 200 snapshot or a 304 revalidation.
  function deskFreshness({ nowMs, online = true, startedMs, lastConfirmMs = null, streamOpen = false,
    staleAfterMs = STALE_AFTER_MS }) {
    const hasSnapshot = Number.isFinite(lastConfirmMs);
    const ageMs = hasSnapshot ? Math.max(0, nowMs - lastConfirmMs) : null;
    const fresh = online && hasSnapshot && ageMs <= staleAfterMs;
    let state;
    if (!online) state = "Disconnected";
    else if (!hasSnapshot) state = nowMs - startedMs > DISCONNECTED_AFTER_MS ? "Disconnected" : "Syncing";
    else if (!fresh) state = "Stale";
    else state = streamOpen ? "Live" : "Reconnecting";
    return { state, fresh, ageMs, retry: state === "Stale" || state === "Disconnected" || state === "Reconnecting" };
  }

  // Actions that open or change risk from prices on screen wait for a fresh snapshot.
  // Rejecting, closing, cancelling and flattening reduce risk and are priced by the engine, so they stay available.
  const STALE_BLOCKED = [
    /^\/api\/orders\/manual$/,
    /^\/api\/orders\/conditional$/,
    /^\/api\/proposals\/\d+\/approve$/,
    /^\/api\/positions\/\d+\/modify$/,
  ];
  const blockedWhenStale = path => STALE_BLOCKED.some(pattern => pattern.test(path));

  function freshnessLabel(view) {
    if (view.state !== "Stale" || view.ageMs === null) return view.state;
    const s = Math.floor(view.ageMs / 1000);
    return "Stale, " + (s < 60 ? s + "s" : Math.floor(s / 60) + "m " + (s % 60) + "s") + " old";
  }

  const api = { STALE_AFTER_MS, DISCONNECTED_AFTER_MS, deskFreshness, blockedWhenStale, freshnessLabel };
  if (typeof module !== "undefined" && module.exports) module.exports = api;
  else root.SentinelFreshness = api;
})(typeof globalThis !== "undefined" ? globalThis : this);
