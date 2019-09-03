'use strict';
var fs = require('fs');
var path = require('path');
var crypto = require('crypto');

function clone(value) { return JSON.parse(JSON.stringify(value)); }
function FileQueue(file, options) {
  options = options || {};
  this.file = file;
  this.now = options.now || Date.now;
  this.leaseMs = options.leaseMs || 30000;
  this.maxAttempts = options.maxAttempts || 3;
  this.jobs = [];
  this.chain = Promise.resolve();
}

FileQueue.prototype.load = async function () {
  try { this.jobs = JSON.parse(await fs.promises.readFile(this.file, 'utf8')); }
  catch (error) { if (error.code !== 'ENOENT') throw error; }
  if (!Array.isArray(this.jobs)) throw new Error('queue file must contain an array');
  return this;
};

FileQueue.prototype.mutate = function (operation) {
  var self = this;
  var task = this.chain.then(async function () {
    var next = clone(self.jobs);
    var result = operation(next);
    await fs.promises.mkdir(path.dirname(self.file), { recursive: true });
    var temp = self.file + '.' + process.pid + '.' + self.now() + '.tmp';
    await fs.promises.writeFile(temp, JSON.stringify(next, null, 2));
    await fs.promises.rename(temp, self.file);
    self.jobs = next;
    return result;
  });
  this.chain = task.catch(function () {});
  return task;
};

FileQueue.prototype.enqueue = function (payload, options) {
  options = options || {};
  var id = options.id || crypto.randomBytes(16).toString('hex');
  var runAt = options.runAt === undefined ? this.now() : options.runAt;
  return this.mutate(function (jobs) {
    if (jobs.some(function (job) { return job.id === id; })) throw new Error('duplicate job id: ' + id);
    jobs.push({ id: id, payload: payload, status: 'pending', attempts: 0, runAt: runAt, leaseUntil: null, error: null });
    return id;
  });
};

FileQueue.prototype.claim = function () {
  var self = this;
  return this.mutate(function (jobs) {
    var time = self.now();
    var job = jobs.find(function (item) { return (item.status === 'pending' && item.runAt <= time) || (item.status === 'running' && item.leaseUntil <= time); });
    if (!job) return null;
    job.status = 'running';
    job.attempts++;
    job.leaseUntil = time + self.leaseMs;
    job.leaseToken = crypto.randomBytes(12).toString('hex');
    return clone(job);
  });
};

FileQueue.prototype.finish = function (id, leaseToken) {
  return this.mutate(function (jobs) {
    var job = jobs.find(function (item) { return item.id === id && item.status === 'running' && item.leaseToken === leaseToken; });
    if (!job) throw new Error('active lease not found: ' + id);
    job.status = 'done'; job.leaseUntil = null; job.leaseToken = null;
  });
};

FileQueue.prototype.fail = function (id, leaseToken, error, options) {
  options = options || {};
  var self = this;
  return this.mutate(function (jobs) {
    var job = jobs.find(function (item) { return item.id === id && item.status === 'running' && item.leaseToken === leaseToken; });
    if (!job) throw new Error('active lease not found: ' + id);
    job.error = String(error.message || error);
    job.status = job.attempts >= self.maxAttempts ? 'dead' : 'pending';
    job.runAt = self.now() + (options.baseDelayMs || 1000) * Math.pow(2, job.attempts - 1);
    job.leaseUntil = null; job.leaseToken = null;
  });
};

FileQueue.prototype.requeue = function (id) {
  var self = this;
  return this.mutate(function (jobs) {
    var job = jobs.find(function (item) { return item.id === id && item.status === 'dead'; });
    if (!job) throw new Error('dead job not found: ' + id);
    job.status = 'pending'; job.attempts = 0; job.runAt = self.now(); job.error = null;
  });
};

FileQueue.prototype.stats = function () {
  return this.jobs.reduce(function (counts, job) { counts[job.status]++; return counts; }, { pending: 0, running: 0, done: 0, dead: 0 });
};

async function runDue(queue, worker, options) {
  options = options || {};
  var concurrency = options.concurrency || 4;
  if (!Number.isInteger(concurrency) || concurrency < 1) throw new RangeError('concurrency must be positive');
  async function consume() {
    var processed = 0;
    while (true) {
      var job = await queue.claim();
      if (!job) return processed;
      try { await worker(job.payload, job); await queue.finish(job.id, job.leaseToken); }
      catch (error) { await queue.fail(job.id, job.leaseToken, error); }
      processed++;
    }
  }
  var counts = await Promise.all(Array.from({ length: concurrency }, consume));
  return counts.reduce(function (a, b) { return a + b; }, 0);
}

module.exports = { FileQueue: FileQueue, runDue: runDue };
