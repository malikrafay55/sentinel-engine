"use strict";

const test = require("node:test");
const assert = require("node:assert/strict");
const { deskFreshness, blockedWhenStale, freshnessLabel, STALE_AFTER_MS } = require("../../web/freshness.js");

const base = { nowMs: 100000, startedMs: 90000 };

test("initial load is syncing until the first snapshot", () => {
  const view = deskFreshness({ ...base });
  assert.equal(view.state, "Syncing");
  assert.equal(view.fresh, false);
  assert.equal(view.retry, false);
});

test("backend unavailable on first load becomes disconnected after the bounded wait", () => {
  const view = deskFreshness({ nowMs: 120001, startedMs: 100000 });
  assert.equal(view.state, "Disconnected");
  assert.equal(view.retry, true);
});

test("a confirmed snapshot with an open stream is live", () => {
  const view = deskFreshness({ ...base, lastConfirmMs: 99000, streamOpen: true });
  assert.deepEqual([view.state, view.fresh, view.ageMs], ["Live", true, 1000]);
});

test("dropped stream with polling still fresh reports reconnecting", () => {
  const view = deskFreshness({ ...base, lastConfirmMs: 98000, streamOpen: false });
  assert.deepEqual([view.state, view.fresh, view.retry], ["Reconnecting", true, true]);
});

test("stalled connection turns stale after the bounded wait, even if the stream looks open", () => {
  const edge = deskFreshness({ ...base, lastConfirmMs: base.nowMs - STALE_AFTER_MS, streamOpen: true });
  assert.equal(edge.state, "Live");
  const view = deskFreshness({ ...base, lastConfirmMs: base.nowMs - STALE_AFTER_MS - 1, streamOpen: true });
  assert.deepEqual([view.state, view.fresh, view.retry], ["Stale", false, true]);
  assert.equal(freshnessLabel({ ...view, ageMs: 42000 }), "Stale, 42s old");
  assert.equal(freshnessLabel({ ...view, ageMs: 125000 }), "Stale, 2m 5s old");
});

test("browser offline is disconnected and never fresh", () => {
  const view = deskFreshness({ ...base, online: false, lastConfirmMs: 99900, streamOpen: true });
  assert.deepEqual([view.state, view.fresh], ["Disconnected", false]);
});

test("recovery returns to live as soon as a confirmation lands", () => {
  const stale = deskFreshness({ ...base, lastConfirmMs: 50000 });
  assert.equal(stale.state, "Stale");
  const recovered = deskFreshness({ ...base, lastConfirmMs: base.nowMs, streamOpen: true });
  assert.deepEqual([recovered.state, recovered.fresh], ["Live", true]);
});

test("only risk-opening actions wait for fresh data", () => {
  for (const path of ["/api/orders/manual", "/api/orders/conditional", "/api/proposals/7/approve", "/api/positions/3/modify"])
    assert.equal(blockedWhenStale(path), true, path);
  for (const path of ["/api/proposals/7/reject", "/api/positions/3/close", "/api/orders/9/cancel", "/api/desk/flatten-all",
    "/api/settings/mode", "/api/positions/3/journal"])
    assert.equal(blockedWhenStale(path), false, path);
});
