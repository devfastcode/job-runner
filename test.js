'use strict';
var assert = require('assert');
var runJobs = require('./index').runJobs;

(async function () {
  var active = 0;
  var peak = 0;
  var results = await runJobs([30, 5, 10], async function (ms) {
    active++;
    peak = Math.max(peak, active);
    await new Promise(function (resolve) { setTimeout(resolve, ms); });
    active--;
    return ms;
  }, { concurrency: 2 });
  assert.strictEqual(peak, 2);
  assert.deepStrictEqual(results.map(function (item) { return item.value; }), [30, 5, 10]);
  var calls = 0;
  var delays = [];
  var retry = await runJobs(['a'], async function () {
    if (++calls < 3) throw new Error('again');
    return 'done';
  }, { retries: 2, baseDelayMs: 5, sleep: async function (ms) { delays.push(ms); } });
  assert.deepStrictEqual(delays, [5, 10]);
  assert.strictEqual(retry[0].attempts, 3);
  console.log('Worker pool checks passed');
})().catch(function (error) { console.error(error); process.exitCode = 1; });
