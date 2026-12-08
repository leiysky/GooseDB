import assert from "node:assert/strict";
import test, { type TestContext } from "node:test";
import { api, ApiError, errorFromResponse } from "../src/api.ts";

function respond(t: TestContext, status: number, body: string, contentType = "application/json") {
  const original = globalThis.fetch;
  const calls: { url: string; init?: RequestInit }[] = [];
  globalThis.fetch = (async (url: string, init?: RequestInit) => {
    calls.push({ url, init });
    return new Response(body, { status, headers: { "Content-Type": contentType } });
  }) as typeof fetch;
  t.after(() => {
    globalThis.fetch = original;
  });
  return calls;
}

test("JSON error details become typed ApiErrors", async (t) => {
  respond(t, 400, JSON.stringify({ error: "Unknown column <b>", error_code: "invalid_sql", sql_location: { offset: 7 } }));
  const error = await api.submitJob({ sql: "SELECT <b>" }).then(
    () => assert.fail("accepted"),
    (e: unknown) => e,
  );
  assert.ok(error instanceof ApiError);
  assert.equal(error.status, 400);
  assert.equal(error.code, "invalid_sql");
  assert.equal(error.message, "Unknown column <b>");
  assert.deepEqual(error.location, { offset: 7 });
});

test("non-JSON error pages are reported briefly", () => {
  const page = `<html>${"x".repeat(5000)}</html>`;
  const error = errorFromResponse(502, page);
  assert.equal(error.status, 502);
  assert.equal(error.code, undefined);
  assert.ok(error.message.length <= 301 && error.message.startsWith("<html>"));
  assert.equal(errorFromResponse(503, "").message, "HTTP 503");
  assert.equal(errorFromResponse(500, "  \n").message, "HTTP 500");
  assert.equal(errorFromResponse(500, '{"error":').message, '{"error":');
  assert.equal(errorFromResponse(500, "[1]").message, "[1]");
  assert.equal(errorFromResponse(404, JSON.stringify({ error: 7 })).message, '{"error":7}');
});

test("a 2xx response that is not JSON is an error, not a null record", async (t) => {
  respond(t, 200, "<!doctype html><title>Console</title>", "text/html");
  await assert.rejects(api.pollJob(5), (e: unknown) => e instanceof ApiError && /Expected a JSON response/.test(e.message));
});

test("successful JSON responses and empty bodies pass through", async (t) => {
  const calls = respond(t, 200, JSON.stringify({ job_id: 5, state: "RUNNING", note: "<script>alert(1)</script>" }));
  const job = await api.pollJob(5, 250);
  assert.equal(job.state, "RUNNING");
  assert.equal((job as unknown as { note: string }).note, "<script>alert(1)</script>");
  assert.equal(calls[0].url, "/api/v1/jobs/5?wait_ms=250");
  t.mock.method(globalThis, "fetch", async () => new Response(null, { status: 204 }));
  assert.equal(await api.cancelJob(5), null);
});
