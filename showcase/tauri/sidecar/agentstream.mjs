// gg-agent also rejects a stream's result promise when a request fails. Nothing awaits it while we iterate,
// so Node treats it as unhandled and exits. The error still reaches the caller through the events.
export function agentEvents(stream) {
  const events = stream[Symbol.asyncIterator](); // claim the events first so then() doesn't drain them
  stream.then(undefined, () => {});
  return events;
}

/** Calls onStall once nothing has arrived for `ms`. A tool running (it may be waiting on the user) pauses it. */
export function stallWatch(ms, onStall) {
  const tools = new Set();
  let timer = null, done = false;
  const arm = () => {
    clearTimeout(timer); timer = null;
    if (!done && !tools.size) timer = setTimeout(() => { done = true; onStall(); }, ms);
  };
  arm();
  return {
    event(e) {
      if (e?.type === 'tool_call_start') tools.add(e.toolCallId);
      else if (e?.type === 'tool_call_end') tools.delete(e.toolCallId);
      arm();
    },
    stop() { done = true; clearTimeout(timer); },
  };
}

// The fields servers send thinking in: reasoning_content, reasoning, reasoning_text.
const THINKING = /"reasoning(_content|_text)?":\s*"[^"]/;
/** A fetch that calls onThinking for each streamed chunk with thinking in it. gg-agent drops thinking from a model
 *  that isn't known to think, so stallWatch would take a long think for silence. Pings don't count: a server can
 *  keep sending them after its model has hung. */
export function thinkingFetch(onThinking, doFetch = (...a) => fetch(...a)) {
  return async (url, init) => {
    const res = await doFetch(url, init);
    if (!res.body || !res.headers.get('content-type')?.includes('text/event-stream')) return res;
    const text = new TextDecoder();
    const tap = new TransformStream({
      transform(chunk, out) {
        if (THINKING.test(text.decode(chunk, { stream: true }))) onThinking();
        out.enqueue(chunk);
      },
    });
    return new Response(res.body.pipeThrough(tap), { status: res.status, statusText: res.statusText, headers: res.headers });
  };
}
