import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';
import vm from 'node:vm';
import { BroadcastChannel } from 'node:worker_threads';
import { buildClient } from '../scripts/build-client.mjs';

if (!navigator.locks) {
  console.log('跳过交接订阅多标签页测试：当前 Node.js 未提供 Web Locks');
  process.exit(0);
}

const { source } = await buildClient({ dryRun: true });
const snapshot = revision => ({
  revision,
  state: revision === 1 ? 'idle' : 'awaiting_human',
  active: revision === 1 ? null : {
    handoffId: 'browser-login',
    sessionId: 'browser-session',
    state: 'awaiting_human',
    revision,
  },
});

const streams = new Map();
let revision = 1;
let peakStreams = 0;
let streamAttempts = 0;
let streamFailureStatus = 0;
const frame = res => res.write(`data: ${JSON.stringify(snapshot(revision))}\n\n`);
const server = createServer((req, res) => {
  if (req.url.endsWith('/stream')) {
    streamAttempts++;
    if (streamFailureStatus) {
      res.writeHead(streamFailureStatus);
      res.end();
      return;
    }
    streams.set(res, req.headers['x-test-tab']);
    peakStreams = Math.max(peakStreams, streams.size);
    res.once('close', () => streams.delete(res));
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    frame(res);
    return;
  }
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(JSON.stringify(snapshot(revision)));
});
await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
const origin = `http://127.0.0.1:${server.address().port}`;

const sessions = [];
function openTab(name, timerScale = 1) {
  let definition;
  const sandbox = {
    navigator: { locks: navigator.locks },
    BroadcastChannel,
    URL, URLSearchParams, AbortController, TextDecoder, clearTimeout,
    setTimeout: (callback, ms, ...args) => setTimeout(callback, Math.max(1, ms * timerScale), ...args),
    fetch: (url, options) => fetch(new URL(url, origin), {
      ...options,
      headers: { ...options?.headers, 'x-test-tab': name },
    }),
    __wcuEnableTestHooks: true,
    window: { __ModuleLoader__: { load: entry => { definition = entry; } } },
  };
  vm.runInNewContext(source, sandbox, { filename: 'client.js' });
  const module = definition.factory(() => ({ createElement: () => null }));
  module.apply({ effect() {}, inject() {}, slots: { inject() {} }, locale: {} });
  const store = sandbox.__wcuTestHooks.handoffClientStore;
  const tab = { name, read: store.getSnapshot, close: store.start() };
  sessions.push(tab);
  return tab;
}

async function waitFor(check, description) {
  for (let i = 0; i < 200; i++) {
    if (check()) return;
    await delay(20);
  }
  assert.fail(description);
}

try {
  const tabs = Array.from({ length: 7 }, (_, i) => openTab(String(i)));
  await waitFor(() => tabs.every(tab => tab.read().revision === 1), '所有标签页应加载初始状态');
  assert.equal(peakStreams, 1, '七个标签页应只打开一条交接事件流');

  const publish = () => {
    revision++;
    for (const stream of streams.keys()) frame(stream);
  };
  const hasCurrentHandoff = tab => tab.read().active?.revision === revision;
  publish();
  await waitFor(() => tabs.every(hasCurrentHandoff), '所有标签页应收到实时接管状态');

  const leader = tabs.find(tab => tab.name === [...streams.values()][0]);
  const follower = tabs.find(tab => tab !== leader);
  follower.close();
  const survivors = tabs.filter(tab => tab !== leader && tab !== follower);
  publish();
  await waitFor(() => [leader, ...survivors].every(hasCurrentHandoff), '关闭订阅者后其他标签页仍应更新');
  assert.equal([...streams.values()][0], leader.name, '关闭订阅者不应更换流');

  leader.close();
  await waitFor(() => streams.size === 1 && ![...streams.values()].includes(leader.name), '关闭连接持有页后应由另一页接手');
  publish();
  await waitFor(() => survivors.every(hasCurrentHandoff), '更换连接持有页后仍应收到接管状态');

  const [oldStream] = streams.keys();
  oldStream.destroy();
  revision++;
  await waitFor(() => streams.size === 1 && !streams.has(oldStream), '断线后应重新打开交接事件流');
  await waitFor(() => survivors.every(hasCurrentHandoff), '重连首帧应同步到其他标签页');

  const lateTab = openTab('late');
  await waitFor(() => hasCurrentHandoff(lateTab), '新开标签页应获取已有接管状态');
  assert.equal(peakStreams, 1, '关闭页面和断线重连期间也只允许占用一条交接事件流');

  for (const tab of sessions.splice(0)) tab.close();
  await waitFor(() => streams.size === 0, '关闭全部标签页应断开交接流');

  const recover = async (status, failedAttempts) => {
    const before = streamAttempts;
    streamFailureStatus = status;
    const waiting = Array.from({ length: 7 }, (_, i) => openTab(`retry-${i}`, 0.03));
    await waitFor(() => streamAttempts - before >= failedAttempts, '应持续尝试打开交接流');
    revision++;
    await waitFor(() => waiting.every(hasCurrentHandoff), '流不可用期间，轮询仍应将接管状态传到各页');

    streamFailureStatus = 0;
    await waitFor(() => streams.size === 1, `接口从 ${status} 恢复后应自动建立一条共享流`);
    publish();
    await waitFor(() => waiting.every(hasCurrentHandoff), '恢复流后，所有标签页仍应收到实时接管状态');
    for (const tab of sessions.splice(0)) tab.close();
    await waitFor(() => streams.size === 0, '关闭测试页应释放恢复后的流');
  };

  await recover(503, 6);
  await recover(404, 1);
  assert.equal(peakStreams, 1, '恢复时也只能打开一条共享事件流');
} finally {
  for (const tab of sessions) tab.close();
  server.close();
  server.closeAllConnections();
}
console.log('交接订阅多标签页测试通过');
