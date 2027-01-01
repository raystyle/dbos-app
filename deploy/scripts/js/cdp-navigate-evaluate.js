// worker-browser 白名单脚本：CDP navigate + evaluate——产出结构化行
// 契约（与 nu 同构）：`node cdp-navigate-evaluate.js <job.json>`
// job = {job_id, workflow_id, inputs: [], params: {
//   url: "https://...",            // 必填：目标页
//   expression: "({...})"          // 可选：页面内求值（默认取 title+text）
// }}
// 产出：{rows: [{url, title, text, evaluated}]}
// CDP 连接：CDP_WS 环境变量（ws://chrome:9222/devtools/browser/... 或 http 端点）
// 无 ws 库时用 http /json/version 拉端点 + 原生 WebSocket(无依赖纯 node)
const fs = require('fs');
const http = require('http');
// chrome 111+ 拒非 IP/localhost 的 Host header（DNS 名直连判例）——
// 请求带 Host: localhost 绕（容器网络内仍是直连 chrome IP）
const httpGet = (url) => new Promise((resolve, reject) => {
  const u = new URL(url);
  const req = http.get({
    host: u.hostname,
    port: u.port || 80,
    path: u.pathname + u.search,
    headers: { Host: 'localhost' },
  }, (res) => {
    let d = '';
    res.on('data', (c) => d += c);
    res.on('end', () => resolve(JSON.parse(d)));
  });
  req.on('error', reject);
});

async function main() {
  const job = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  const params = job.params || {};
  const url = params.url;
  if (!url) { console.error('params.url required'); process.exit(1); }
  const cdpHttp = process.env.CDP_HTTP || 'http://127.0.0.1:9222';

  // 取 target（新建 tab 或复用第一个 page target）
  const targets = await httpGet(`${cdpHttp}/json/list`);
  let page = targets.find((t) => t.type === 'page');
  if (!page) { console.error('no page target'); process.exit(1); }

  // 极简 CDP 客户端：ws 帧手工组包（避免依赖）——只用 Page.navigate + Runtime.evaluate
  const WebSocket = (await import('ws')).default || (await import('ws'));
  // chrome 自报的 ws URL 带请求 Host（localhost 无端口）——重写为 CDP_HTTP 的
  // 实际主机:端口（chrome 111+ Host 校验判例的连带坑）
  const cdpBase = new URL(process.env.CDP_HTTP || 'http://127.0.0.1:9222');
  const wsUrl = page.webSocketDebuggerUrl.replace(
    /^ws:\/\/[^/]+\//, `ws://${cdpBase.hostname}:${cdpBase.port || 9222}/`);
  const ws = new WebSocket(wsUrl, { perMessageDeflate: false, headers: { Host: 'localhost' } });
  await new Promise((res, rej) => { ws.once('open', res); ws.once('error', rej); });

  let seq = 0;
  const pending = new Map();
  ws.on('message', (raw) => {
    const msg = JSON.parse(raw.toString());
    if (msg.id && pending.has(msg.id)) {
      const { resolve, reject } = pending.get(msg.id);
      pending.delete(msg.id);
      if (msg.error) reject(new Error(JSON.stringify(msg.error)));
      else resolve(msg.result);
    }
  });
  const send = (method, params = {}) => new Promise((resolve, reject) => {
    const id = ++seq;
    pending.set(id, { resolve, reject });
    ws.send(JSON.stringify({ id, method, params }));
  });

  await send('Page.enable');
  await send('Page.navigate', { url });
  // 等 load（简化：轮询 document.readyState —— Runtime.evaluate）
  await new Promise((r) => setTimeout(r, (params.settle_ms || 2000)));
  let ready = '';
  for (let i = 0; i < 20; i++) {
    const ev = await send('Runtime.evaluate', { expression: 'document.readyState', returnByValue: true });
    ready = ev.result.value;
    if (ready === 'complete') break;
    await new Promise((r) => setTimeout(r, 500));
  }

  const expression = params.expression ||
    '({title: document.title, text: (document.body ? document.body.innerText : "").slice(0, 10000)})';
  const ev = await send('Runtime.evaluate', { expression, returnByValue: true });
  const evaluated = ev.result.value || null;
  const title = evaluated && evaluated.title !== undefined ? evaluated.title : '';

  ws.close();
  console.log(JSON.stringify({
    rows: [{
      url, title: String(title), ready,
      evaluated,
      job_id: job.job_id, workflow_id: job.workflow_id,
    }],
  }));
}
main().catch((e) => { console.error(String(e)); process.exit(1); });
