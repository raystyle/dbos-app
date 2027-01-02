// worker-browser 白名单脚本:渲染后指纹采集(post-render fingerprint)
// 契约:`node fingerprint.js <job.json>` params={url, timeout_ms?}
// 产出:rows[{url, title, fp:{dom_count, nav_items, inputs, class_top,
//   build_vars, globals, scripts, text_hash}}]
// 判例来源(research:evo-2027-01-02-post-render-fingerprint):
// - wappalyzergo 采集契约(单次 Evaluate 批量返回,规则不 eval)
// - upwind DeploymentFingerprint(buildId/assetSet——Next.js 变体区分)
// - NDStudy SimHash(动态噪声——文本 hash 只取稳定结构)
// - spa-hydration 坑:network idle 等待(见 cdp-navigate-evaluate 同款)
const fs = require('fs');
const http = require('http');
const crypto = require('crypto');

const httpGet = (url) => new Promise((resolve, reject) => {
  const u = new URL(url);
  const req = http.get({
    host: u.hostname, port: u.port || 80,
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
  const deadlineMs = params.timeout_ms || 20000;
  const t0 = Date.now();

  const targets = await httpGet(`${cdpHttp}/json/list`);
  const page = targets.find((t) => t.type === 'page');
  if (!page) { console.error('no page target'); process.exit(1); }

  const WebSocket = (await import('ws')).default || (await import('ws'));
  const cdpBase = new URL(cdpHttp);
  const wsUrl = page.webSocketDebuggerUrl.replace(
    /^ws:\/\/[^/]+\//, `ws://${cdpBase.hostname}:${cdpBase.port || 9222}/`);
  const ws = new WebSocket(wsUrl, { perMessageDeflate: false, headers: { Host: 'localhost' } });
  await new Promise((res, rej) => { ws.once('open', res); ws.once('error', rej); });

  let seq = 0;
  const pending = new Map();
  let inflight = 0, lastActivity = Date.now();
  const events = { load: false, dcl: false };
  const xhrUrls = [];
  ws.on('message', (raw) => {
    const m = JSON.parse(raw.toString());
    if (m.id && pending.has(m.id)) {
      const { resolve, reject } = pending.get(m.id);
      pending.delete(m.id);
      if (m.error) reject(new Error(JSON.stringify(m.error)));
      else resolve(m.result);
      return;
    }
    if (m.method === 'Page.loadEventFired') events.load = true;
    if (m.method === 'Page.domContentEventFired') events.dcl = true;
    if (m.method === 'Network.requestWillBeSent') {
      inflight++; lastActivity = Date.now();
      // XHR/fetch 端点面(katana 判例:API 端点是指纹强证据)
      if (['XHR', 'Fetch'].includes(m.params.type)) {
        xhrUrls.push(m.params.request.url.slice(0, 120));
      }
    }
    if (m.method === 'Network.loadingFinished' || m.method === 'Network.loadingFailed') {
      inflight--; lastActivity = Date.now();
    }
  });
  const send = (method, params2 = {}) => new Promise((resolve, reject) => {
    const id = ++seq;
    pending.set(id, { resolve, reject });
    ws.send(JSON.stringify({ id, method, params: params2 }));
  });

  await send('Page.enable');
  await send('Network.enable');
  if (page.url && page.url !== 'about:blank') {
    await send('Page.navigate', { url: 'about:blank' });
    await new Promise((r) => setTimeout(r, 300));
  }
  await send('Page.navigate', { url });

  // network-idle 等待(SPA 渲染完成信号)
  const stoppedBy = await new Promise((resolve) => {
    const check = () => {
      const idle = inflight <= 0 && Date.now() - lastActivity > 600;
      if (idle && (events.load || events.dcl)) return resolve('network-idle');
      if (Date.now() - t0 > deadlineMs) return resolve('timeout');
      setTimeout(check, 100);
    };
    check();
  });

  // 指纹表达式(单次 Evaluate 批量——wappalyzergo 契约)
  const expression = `(() => {
    const els = document.querySelectorAll('*');
    const tags = {};
    for (const e of els) tags[e.tagName] = (tags[e.tagName] || 0) + 1;
    const stableText = [...document.querySelectorAll('nav a, aside a, button, th')]
      .map(e => (e.textContent || '').trim()).filter(t => t && t.length < 25);
    const vars = [...document.documentElement.attributes]
      .map(a => a.name + '=' + a.value).slice(0, 15);
    return {
      dom_count: els.length,
      tag_stats: tags,
      nav_items: [...document.querySelectorAll('a')].map(a => a.textContent.trim())
        .filter(t => t && t.length < 20).slice(0, 50),
      inputs: [...document.querySelectorAll('input,button')].map(i =>
        i.tagName + ':' + (i.type || '') + ':' +
        ((i.textContent || i.placeholder || '').trim().slice(0, 20))).slice(0, 25),
      class_top: [...new Set([...document.querySelectorAll('[class]')]
        .flatMap(e => [...e.classList]))].filter(c => !c.startsWith('_')).slice(0, 30),
      css_vars: vars,
      globals: Object.keys(window).filter(k =>
        /^(next|__next|webpack|react|__NUXT__)/i.test(k)).slice(0, 15),
      scripts: [...document.querySelectorAll('script[src]')]
        .map(s => s.src.split('/').pop().slice(0, 45)),
      build_id: (window.__NEXT_DATA__ && window.__NEXT_DATA__.buildId) ||
        (document.querySelector('meta[name="next-head-count"]') ? 'app-router' : ''),
      stable_text: stableText.slice(0, 40),
    };
  })()`;
  let evaluated = null;
  try {
    const ev = await send('Runtime.evaluate', { expression, returnByValue: true });
    evaluated = ev.result.value || null;
  } catch (e) { evaluated = null; }

  // 稳定文本 hash(NDStudy SimHash 简化形:排序后 sha256——动态噪声
  // [时间戳/任务名]已由 nav/button 白名单过滤)
  const stableStr = evaluated ? JSON.stringify([
    evaluated.nav_items, evaluated.inputs, evaluated.class_top, evaluated.css_vars,
  ]) : '';
  const text_hash = crypto.createHash('sha256').update(stableStr).digest('hex').slice(0, 16);

  ws.close();
  console.log(JSON.stringify({
    rows: [{
      url,
      title: evaluated ? '' : '',
      // text 键 = 指纹 JSON(worker-browser publish 面 evaluated.text
      // 契约——指纹经 R2 cleaned/ 落盘全量保留)
      text: JSON.stringify({ fp: evaluated, fp_hash: text_hash, xhr: xhrUrls.slice(0, 20), stopped_by: stoppedBy }),
      ready: stoppedBy,
      elapsed_ms: Date.now() - t0,
      fp_hash: text_hash,
      job_id: job.job_id, workflow_id: job.workflow_id,
    }],
  }));
}
main().catch((e) => { console.error(String(e)); process.exit(1); });
