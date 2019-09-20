# Job Runner

A dependency-free worker pool for API integrations and background processing. It bounds concurrency, retries transient failures with exponential backoff, preserves input order, and reports failures per job.

```js
const { runJobs } = require('./index');
runJobs(['a', 'b'], async id => ({ id, status: 'processed' }), {
  concurrency: 2,
  retries: 3,
  baseDelayMs: 200
}).then(console.log);
```

Run `npm test` with Node.js 12 or newer. `runJobs` is an in-process worker pool. The durable queue below supports restart persistence.

## Durable queue

`FileQueue` adds persisted jobs, delayed execution, leases, exponential retry delays, and a dead-letter state. `runDue` processes the jobs ready at the current time.

```js
const { FileQueue, runDue } = require('./queue');
(async function () {
  const queue = await new FileQueue('./data/jobs.json').load();
  await queue.enqueue({ recipient: 'ops@example.org', subject: 'Report ready' });
  await runDue(queue, async payload => sendEmail(payload), { concurrency: 4 });
})();
```

Handlers should be idempotent because an expired lease can cause a job to run again. A lease token prevents an old worker from completing a job reclaimed by another worker. Use `node cli.js jobs.json stats` to inspect counts and `node cli.js jobs.json requeue <id>` to retry a dead job. The file store is suitable for one process; use a transactional shared queue for multi-node deployments.

Historical commit dates in this repository were reconstructed in 2026 for a portfolio timeline. The repository and implementation were created in 2026.
