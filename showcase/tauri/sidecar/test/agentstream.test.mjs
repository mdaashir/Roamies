// Failed agent requests must not crash the sidecar. Run: npm test
import assert from 'node:assert/strict';
import http from 'node:http';
import { Agent, AgentStream } from '@kenkaiiii/gg-agent';
import { agentEvents, stallWatch, thinkingFetch } from '../agentstream.mjs';

const unhandled = [];
process.on('unhandledRejection', (e) => unhandled.push(e));

async function* failing() { yield { type: 'text_delta', text: 'Hi' }; throw new Error('Insufficient Balance'); }

// Regression: a provider error (no credits, bad sign-in) left an unhandled rejection that killed the sidecar.
const seen = [];
await assert.rejects(async () => {
  for await (const e of agentEvents(new AgentStream(failing(), () => {}))) seen.push(e.type);
}, /Insufficient Balance/, 'the error still reaches the caller');
assert.deepEqual(seen, ['text_delta'], 'events before the error still arrive');
await new Promise((r) => setTimeout(r, 50));
assert.deepEqual(unhandled, [], 'no unhandled rejection');

async function* ok() { yield { type: 'text_delta', text: 'OK' }; return 'done'; }
const types = [];
for await (const e of agentEvents(new AgentStream(ok(), () => {}))) types.push(e.type);
assert.deepEqual(types, ['text_delta'], 'a normal run is unchanged');
// Regression: a request that stopped hearing back from the model waited forever with no word to the user.
{
  const wait = (ms) => new Promise((r) => setTimeout(r, ms));
  let stalls = 0;
  const w = stallWatch(60, () => stalls++);
  await wait(30); w.event({ type: 'text_delta' }); await wait(40);
  assert.equal(stalls, 0, 'each event restarts the wait');
  await wait(40);
  assert.equal(stalls, 1, 'silence past the limit stalls, once');
  let held = 0;
  const t = stallWatch(40, () => held++);
  t.event({ type: 'tool_call_start', toolCallId: 'a' }); await wait(80);
  assert.equal(held, 0, 'a running tool (maybe waiting on the user) pauses it');
  t.event({ type: 'tool_call_end', toolCallId: 'a' }); await wait(60);
  assert.equal(held, 1, 'the wait starts again once the tool is done');
  let stopped = 0;
  const u = stallWatch(30, () => stopped++); u.stop(); await wait(50);
  assert.equal(stopped, 0, 'stop() cancels it');
}
// Regression: a model on an added server that thinks without the app knowing it does was cut off mid-thought, because
// gg-agent drops that thinking. A server that only sends pings still stalls.
{
  const server = http.createServer((req, res) => {
    req.resume();
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    const send = (delta, finish_reason = null) => res.write(`data: ${JSON.stringify({ id: 'x', object: 'chat.completion.chunk', created: 1, model: 'm', choices: [{ index: 0, delta, finish_reason }] })}\n\n`);
    const hung = req.url.startsWith('/hung');
    let n = 0;
    const tick = setInterval(() => {
      if (hung) return res.write(': ping\n\n');
      if (n++ < 20) return send({ reasoning_content: 'hmm ' });
      clearInterval(tick); send({ content: 'Hi there' }); send({}, 'stop'); res.end('data: [DONE]\n\n');
    }, 50);
    res.on('close', () => clearInterval(tick));
  });
  await new Promise((r) => server.listen(0, '127.0.0.1', r));
  const ask = async (at) => {
    const ctl = new AbortController();
    let stalled = false, text = '';
    const w = stallWatch(400, () => { stalled = true; ctl.abort(); });
    const agent = new Agent({
      provider: 'local', model: 'm', system: 's', maxTurns: 1, signal: ctl.signal, apiKey: 'test',
      baseUrl: `http://127.0.0.1:${server.address().port}/${at}`, fetch: thinkingFetch(() => w.event()),
    });
    try { for await (const e of agentEvents(agent.prompt('Hi'))) { w.event(e); if (e.type === 'text_delta') text += e.text; } } catch (e) { if (!stalled) throw e; }
    w.stop();
    return { stalled, text };
  };
  assert.deepEqual(await ask('thinks'), { stalled: false, text: 'Hi there' }, 'thinking past the limit is waited for');
  assert.deepEqual(await ask('hung'), { stalled: true, text: '' }, 'pings alone are not an answer');
  server.closeAllConnections(); server.close();
}
console.log('agent stream ok');
