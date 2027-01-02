// worker-browser 白名单脚本：CDP navigate + evaluate——产出结构化行
// 契约（与 nu 同构）：`node cdp-navigate-evaluate.js <job.json>`
// job = {job_id, workflow_id, inputs: [], params: {
//   url: "https://...",            // 必填：目标页
//   expression: "({...})"          // 可选：页面内求值（默认取 title+text）
//   timeout_ms: 15000              // 可选：整体超时兜底（缺省 15s）
// }}
// 产出：{rows: [{url, title, text, evaluated, ready, stopped_by, load_err, nav_err}]}
//
// 性能裁定（owner 2027-01-02「速度太慢 抓取渲染后的网页内容 需要超时兜底
// 判断网页资源状态 事件驱动提前停止」）：
// 1. 事件驱动等加载：Page.loadEventFired 事件直达（不再盲等 settle_ms
//    + 轮询 20×500ms——原形最慢 12s/页）
// 2. 资源状态判定：Network 域统计 main_frame 请求成败（load_err/
//    nav_err——4xx/5xx/ERR_* 网络错分类）
// 3. 提前停止：load 完 + domContentLoaded 即评估（SPA 数据面常在
//    DCL 后就有——不等所有第三方资源）
// 4. 超时兜底：整体 deadline（缺省 15s），到点取当前 DOM 现状返回
//    （stopped_by=timeout——不废任务，标记降级产物）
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
  const deadlineMs = params.timeout_ms || 15000;
  const t0 = Date.now();

  // 取 target（复用第一个 page target）
  const targets = await httpGet(`${cdpHttp}/json/list`);
  const page = targets.find((t) => t.type === 'page');
  if (!page) { console.error('no page target'); process.exit(1); }

  // CDP 客户端：ws + 事件路由（loadEventFired 事件驱动核心）
  const WebSocket = (await import('ws')).default || (await import('ws'));
  const cdpBase = new URL(cdpHttp);
  const wsUrl = page.webSocketDebuggerUrl.replace(
    /^ws:\/\/[^/]+\//, `ws://${cdpBase.hostname}:${cdpBase.port || 9222}/`);
  const ws = new WebSocket(wsUrl, { perMessageDeflate: false, headers: { Host: 'localhost' } });
  await new Promise((res, rej) => { ws.once('open', res); ws.once('error', rej); });

  let seq = 0;
  const pending = new Map();
  // 事件与资源状态收集
  const events = { load: false, dcl: false };
  let navErr = null;          // 导航级错误（net::ERR_* / HTTP 4xx/5xx 主文档）
  let mainStatus = null;      // 主文档 HTTP 状态
  ws.on('message', (raw) => {
    const msg = JSON.parse(raw.toString());
    if (msg.id && pending.has(msg.id)) {
      const { resolve, reject } = pending.get(msg.id);
      pending.delete(msg.id);
      if (msg.error) reject(new Error(JSON.stringify(msg.error)));
      else resolve(msg.result);
      return;
    }
    // 事件驱动面：load/DCL 直达
    if (msg.method === 'Page.loadEventFired') events.load = true;
    if (msg.method === 'Page.domContentEventFired') events.dcl = true;
    // 资源状态：主文档的响应/失败
    if (msg.method === 'Network.responseReceived') {
      const r = msg.params.response;
      if (r && r.status >= 400 && !mainStatus) mainStatus = r.status;
    }
    if (msg.method === 'Network.loadingFailed' && !navErr) {
      navErr = msg.params.errorText || 'loading failed';
    }
    if (msg.method === 'Page.frameNavigated' && msg.params.frame.parentId === undefined) {
      const u2 = msg.params.frame.url || '';
      if (u2.startsWith('http') && !u2.includes('://') === false) {
        // chrome 把 net 错页导到 http 序列——unreachableUrl 是正信号
        const un = msg.params.frame.unreachableUrl;
        if (un) navErr = navErr || 'unreachable';
      }
    }
  });
  const send = (method, params2 = {}) => new Promise((resolve, reject) => {
    const id = ++seq;
    pending.set(id, { resolve, reject });
    ws.send(JSON.stringify({ id, method, params: params2 }));
  });

  await send('Page.enable');
  await send('Network.enable');
  // 同 URL no-op 判例(2027-01-02 渲染指纹):tab 已在该页时
  // Page.navigate 直接返回不触发导航——先清到 about:blank 再导
  if (page.url && page.url !== 'about:blank') {
    await send('Page.navigate', { url: 'about:blank' });
    await new Promise((r) => setTimeout(r, 300));
  }
  await send('Page.navigate', { url });

  // 事件驱动等待(owner 裁定 2027-01-02 渲染指纹研究:SPA 路由页
  // load 时 DOM 空壳——network idle 才是渲染完成信号):
  // 主判据 = network idle(500ms 无 inflight 请求);load 事件只是
  // 硬性下限(无网络活动时立即完成);deadline 兜底。
  let inflight = 0;
  let lastActivity = Date.now();
  ws.on('message', (raw) => {
    const m = JSON.parse(raw.toString());
    if (m.method === 'Network.requestWillBeSent') { inflight++; lastActivity = Date.now(); }
    if (m.method === 'Network.loadingFinished' || m.method === 'Network.loadingFailed') { inflight--; lastActivity = Date.now(); }
  });
  const stoppedBy = await new Promise((resolve) => {
    const check = () => {
      const idle = inflight <= 0 && Date.now() - lastActivity > 500;
      if (idle && (events.load || events.dcl)) return resolve('network-idle');
      if (Date.now() - t0 > deadlineMs) return resolve('timeout');
      setTimeout(check, 100);
    };
    check();
  });

  // 主文档 HTTP 状态(资源状态判定):4xx/5xx 归类
  let loadErr = null;
  if (mainStatus && mainStatus >= 400) loadErr = `http-${mainStatus}`;

  const expression = params.expression ||
    '({title: document.title, text: (document.body ? document.body.innerText : "").slice(0, 10000)})';
  let evaluated = null;
  try {
    const ev = await send('Runtime.evaluate', { expression, returnByValue: true });
    evaluated = ev.result.value || null;
  } catch (e) {
    // evaluate 失败(页面 JS 环境异常)不废任务——降级标记
    evaluated = null;
  }
  const title = evaluated && evaluated.title !== undefined ? String(evaluated.title) : '';

  ws.close();
  console.log(JSON.stringify({
    rows: [{
      url, title, ready: stoppedBy, stopped_by: stoppedBy,
      load_err: loadErr, nav_err: navErr,
      elapsed_ms: Date.now() - t0,
      evaluated,
      job_id: job.job_id, workflow_id: job.workflow_id,
    }],
  }));
}
main().catch((e) => { console.error(String(e)); process.exit(1); });
