'use strict';
var assert = require('assert');
var fs = require('fs');
var os = require('os');
var path = require('path');
var FileQueue = require('./queue').FileQueue;
var runDue = require('./queue').runDue;

(async function () {
  var dir = fs.mkdtempSync(path.join(os.tmpdir(), 'job-runner-'));
  var file = path.join(dir, 'jobs.json');
  var time = 0;
  try {
    var queue = await new FileQueue(file, { now: function () { return time; }, leaseMs: 10, maxAttempts: 2 }).load();
    await queue.enqueue({ task: 'report' }, { id: 'one' });
    var first = await queue.claim();
    time = 11;
    var second = await queue.claim();
    assert.strictEqual(second.attempts, 2);
    await assert.rejects(queue.finish('one', first.leaseToken), /active lease/);
    await queue.fail('one', second.leaseToken, new Error('offline'));
    assert.strictEqual(queue.stats().dead, 1);
    await queue.requeue('one');
    assert.strictEqual(queue.stats().pending, 1);
    assert.strictEqual(await runDue(queue, async function () {}), 1);
    assert.strictEqual((await new FileQueue(file).load()).stats().done, 1);
    console.log('Durable queue checks passed');
  } finally {
    if (fs.existsSync(file)) fs.unlinkSync(file);
    fs.rmdirSync(dir);
  }
})().catch(function (error) { console.error(error); process.exitCode = 1; });
