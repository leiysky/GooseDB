// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import assert from "node:assert/strict";
import http from "node:http";
import {getEventListeners, once} from "node:events";
import test from "node:test";
import {connect} from "./goose.ts";

test("negotiates typed NDJSON, preserves affinity and cancels a submitted job", async t => {
  let cancelled = false;
  const server = http.createServer(async (req, res) => {
    res.setHeader("X-Goose-Coordinator-Id", "coord-a");
    assert.equal(req.headers.authorization, "Bearer fixture");
    if (req.url!.endsWith("/results")) {
      assert.equal(req.headers.accept, "application/x-ndjson");
      assert.equal(req.headers["x-goose-coordinator-id"], "coord-a");
      res.setHeader("Content-Type", "application/x-ndjson");
      res.end('{"v":9223372036854775807,"v_2":"2","d":1.2300,"json":{"v":9,"a":[9007199254740993]}}\n');
      return;
    }
    let running = false;
    if (req.method === "POST") {
      const chunks = [];
      for await (const part of req) chunks.push(part);
      const body = JSON.parse(Buffer.concat(chunks).toString());
      assert.match(body.idempotency_key, /^[a-f0-9-]{36}$/);
      if (body.sql === "invalid") {
        res.writeHead(400).end(JSON.stringify({error: "unknown mode", error_code: "invalid_sql"}));
        return;
      }
      if (body.sql === "wait") assert.equal(body.stage_execution_mode, "batch");
      running = body.sql === "running" || body.sql === "wait";
    } else if (req.method === "GET") {
      assert.equal(req.url, "/api/v1/jobs/7?wait_ms=5000");
    } else if (req.method === "DELETE") {
      cancelled = true;
    }
    res.end(JSON.stringify({state: cancelled ? "CANCELLED" : running ? "RUNNING" : "SUCCEEDED",
      job_id: 7, progress: {}, schema: [
        {name:"v",data_type:"INT64"}, {name:"v",data_type:"UINT64"}, {name:"d",data_type:"DECIMAL(9,4)"}
      ]}));
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {server.closeAllConnections(); server.close();});
  const endpoint = "http://127.0.0.1:" + (server.address() as {port:number}).port;
  const client = connect({endpoint, token:"fixture"});
  assert.deepEqual(await client.query("select"), [{v:9223372036854775807n, v_2:2n, d:"1.2300", json:{v:9,a:[9007199254740993n]}}]);
  await assert.rejects(client.submit("select", {params:{v:[NaN]}}), /Non-finite/);
  await assert.rejects(client.submit("select", {params:{v:Infinity}}), /Non-finite/);
  assert.equal((await (await client.submit("wait", {stageExecutionMode:"batch"})).wait()).state, "SUCCEEDED");
  await assert.rejects(client.submit("invalid"), /400.*invalid_sql.*unknown mode/);
  const ac = new AbortController();
  const job = await client.submit("running", {signal:ac.signal});
  ac.abort();
  await job.cancel();
  assert.equal(job.state, "CANCELLED");
  assert.ok(cancelled);
});

test("streams typed results from an authenticated Goose coordinator", async t => {
  const {spawn} = await import("node:child_process");
  const {createInterface} = await import("node:readline");
  const {existsSync} = await import("node:fs");
  const {fileURLToPath} = await import("node:url");
  const binary = new URL("../../target/debug/" + (process.platform === "win32" ? "goose.exe" : "goose"), import.meta.url);
  if (!existsSync(binary)) { t.skip("build the goose CLI for the live test"); return; }
  const fixture = fileURLToPath(new URL("../../scripts/sdk-test-server.py", import.meta.url));
  const server = spawn("python3", [fixture], {stdio: ["pipe", "pipe", "inherit"]});
  const exited = once(server, "close");
  t.after(async () => {server.stdin.end(); await exited;});
  const lines = createInterface({input:server.stdout});
  const {value:endpoint} = await lines[Symbol.asyncIterator]().next();
  assert.ok(endpoint);
  const client = connect({endpoint, token:"sdk-test-fixture"});
  const job = await client.submit("SELECT CAST($v AS BIGINT) AS n, CAST('12.340' AS DECIMAL(9,3)) AS d",
    {params:{v:9007199254740993n}});
  await job.wait();
  assert.ok(await job.progress());
  const rows = [];
  for await (const row of job.result()) rows.push(row);
  assert.deepEqual(rows, [{n:9007199254740993n,d:"12.340"}]);
  const ac = new AbortController();
  const longJob = await client.submit("SELECT SUM(a.l_orderkey + b.l_orderkey) FROM sample.tpch.lineitem a CROSS JOIN sample.tpch.lineitem b", {signal:ac.signal});
  ac.abort();
  await longJob.cancel();
  // DELETE acknowledges the request while an active worker may still be draining.
  const deadline = AbortSignal.timeout(5000);
  while (longJob.state === "RUNNING" || longJob.state === "PROVISIONING" || longJob.state === "QUEUED") {
    await longJob.progress(deadline);
    if ((longJob.state as string) !== "CANCELLED") await new Promise(resolve => setTimeout(resolve, 10));
  }
  assert.equal(longJob.state,"CANCELLED");
});

test("a failed wait releases the caller's abort listener", async t => {
  const server = http.createServer((req, res) => {
    if (req.method === "POST") {
      res.end(JSON.stringify({state: "RUNNING", job_id: 9, progress: {}, schema: []}));
      return;
    }
    // Drop the connection mid-poll so fetch rejects with a network error.
    req.socket.destroy();
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {server.closeAllConnections(); server.close();});
  const endpoint = "http://127.0.0.1:" + (server.address() as {port:number}).port;
  const ac = new AbortController();
  const job = await connect({endpoint}).submit("running", {signal: ac.signal});
  // fetch registers its own listener per request; only the job handle's is under test here.
  const onAbort = (job as unknown as {onAbort: () => void}).onAbort;
  assert.ok(getEventListeners(ac.signal, "abort").includes(onAbort));
  await assert.rejects(job.wait(), /fetch failed/);
  assert.equal(job.state, "RUNNING");
  assert.ok(!getEventListeners(ac.signal, "abort").includes(onAbort));
});
