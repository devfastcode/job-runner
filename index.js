'use strict';

async function runJobs(jobs, worker, options) {
  options = options || {};
  if (!Array.isArray(jobs)) throw new TypeError('jobs must be an array');
  if (typeof worker !== 'function') throw new TypeError('worker must be a function');
  var concurrency = options.concurrency === undefined ? 4 : options.concurrency;
  var retries = options.retries === undefined ? 2 : options.retries;
  var baseDelayMs = options.baseDelayMs === undefined ? 100 : options.baseDelayMs;
  var sleep = options.sleep || function (ms) { return new Promise(function (resolve) { setTimeout(resolve, ms); }); };
  if (!Number.isInteger(concurrency) || concurrency < 1) throw new RangeError('concurrency must be positive');
  if (!Number.isInteger(retries) || retries < 0) throw new RangeError('retries must be nonnegative');
  var results = new Array(jobs.length);
  var next = 0;
  async function consume() {
    while (next < jobs.length) {
      var index = next++;
      for (var attempt = 0; attempt <= retries; attempt++) {
        try {
          var value = await worker(jobs[index], { index: index, attempt: attempt + 1 });
          results[index] = { ok: true, value: value, attempts: attempt + 1 };
          break;
        } catch (error) {
          if (attempt === retries) results[index] = { ok: false, error: String(error.message || error), attempts: attempt + 1 };
          else await sleep(baseDelayMs * Math.pow(2, attempt));
        }
      }
    }
  }
  await Promise.all(Array.from({ length: Math.min(concurrency, jobs.length) }, consume));
  return results;
}

module.exports = { runJobs: runJobs };
