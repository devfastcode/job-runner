'use strict';
var FileQueue = require('./queue').FileQueue;
var args = process.argv.slice(2);
if (args.length < 2) { console.error('Usage: node cli.js <queue.json> stats|list|enqueue|requeue [value]'); process.exitCode = 2; }
else new FileQueue(args[0]).load().then(async function (queue) {
  if (args[1] === 'stats') console.log(JSON.stringify(queue.stats(), null, 2));
  else if (args[1] === 'list') console.log(JSON.stringify(queue.jobs, null, 2));
  else if (args[1] === 'enqueue') console.log(await queue.enqueue(JSON.parse(args[2])));
  else if (args[1] === 'requeue') { await queue.requeue(args[2]); console.log('requeued'); }
  else throw new Error('unknown command');
}).catch(function (error) { console.error(error.message); process.exitCode = 1; });
