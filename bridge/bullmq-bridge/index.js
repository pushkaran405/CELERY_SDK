// Minimal HTTP bridge: celery-sdk (Python) -> BullMQ public API. No BullMQ Redis keys are touched directly.
// Env: REDIS_URL, BRIDGE_TOKEN (required), PORT (default 8089), WORKER_DIR (optional: ./handlers/<task>.js)
const http = require("http");
const fs = require("fs");
const path = require("path");
const IORedis = require("ioredis");
const { Queue, Worker } = require("bullmq");

const token = process.env.BRIDGE_TOKEN;
if (!token) { console.error("BRIDGE_TOKEN is required"); process.exit(1); }
const connection = new IORedis(process.env.REDIS_URL || "redis://localhost:6379", { maxRetriesPerRequest: null });
const queues = new Map();
const getQueue = (n) => { if (!queues.has(n)) queues.set(n, new Queue(n, { connection })); return queues.get(n); };

const json = (res, code, body) => { res.writeHead(code, { "Content-Type": "application/json" }); res.end(JSON.stringify(body)); };
const readBody = (req) => new Promise((ok, bad) => {
  let s = ""; req.on("data", (c) => { s += c; if (s.length > 1.2e6) { bad(new Error("too large")); req.destroy(); } });
  req.on("end", () => { try { ok(s ? JSON.parse(s) : {}); } catch (e) { bad(e); } });
});

const server = http.createServer(async (req, res) => {
  try {
    if (req.headers.authorization !== `Bearer ${token}`) return json(res, 401, { error: "unauthorized" });
    const url = new URL(req.url, "http://x");
    if (req.method === "GET" && url.pathname === "/v1/health") {
      await connection.ping(); return json(res, 200, { ok: true });
    }
    if (req.method === "POST" && url.pathname === "/v1/jobs") {
      const b = await readBody(req);
      if (!b.queue || !b.name || !b.jobId) return json(res, 400, { error: "queue, name, jobId required" });
      const o = b.opts || {};
      // jobId makes BullMQ drop duplicate adds -> ambiguous publishes are safe to retry.
      const job = await getQueue(b.queue).add(b.name, b.data, {
        jobId: b.jobId, priority: o.priority, delay: o.delay || undefined,
        attempts: 1, removeOnComplete: { age: 86400, count: 10000 }, removeOnFail: { age: 604800 },
      });
      return json(res, 200, { id: job.id });
    }
    let m = url.pathname.match(/^\/v1\/queues\/([^/]+)\/jobs\/([^/]+)$/);
    if (req.method === "GET" && m) {
      const job = await getQueue(m[1]).getJob(m[2]);
      if (!job) return json(res, 404, { error: "not found" });
      return json(res, 200, { id: job.id, state: await job.getState(), attemptsMade: job.attemptsMade, failedReason: job.failedReason || null });
    }
    m = url.pathname.match(/^\/v1\/queues\/([^/]+)$/);
    if (req.method === "GET" && m) return json(res, 200, await getQueue(m[1]).getJobCounts("waiting", "delayed", "prioritized", "active", "failed"));
    json(res, 404, { error: "not found" });
  } catch (e) { json(res, 500, { error: String(e.message || e) }); }
});

// Optional Node-side execution: handlers/<task_name>.js exports async (envelope) => void
if (process.env.WORKER_DIR && process.env.WORKER_QUEUES) {
  for (const q of process.env.WORKER_QUEUES.split(",")) {
    new Worker(q, async (job) => {
      const env = job.data;
      if (env.headers && env.headers["x-sdk-shadow"] === "1") return;
      const file = path.join(process.env.WORKER_DIR, `${env.task_name}.js`);
      if (!fs.existsSync(file)) throw new Error(`no handler for ${env.task_name}`);
      await require(file)(env);
    }, { connection });
  }
}
server.listen(process.env.PORT || 8089, () => console.log("bullmq bridge up"));
