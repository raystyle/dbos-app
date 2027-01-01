// js dryrun 冒烟（owner 裁定：lint js dryrun 测试 js）
// 无外联零风险：data: URL 页 + 已知断言——验证 CDP 连接/事件/求值链
// `node dryrun.js` 退出码 0=链路通 1=断言失败
const path = require('path');
const { execFileSync } = require('child_process');
const script = path.join(__dirname, 'cdp-navigate-evaluate.js');
const job = {
  job_id: 'dryrun', workflow_id: 'dryrun',
  inputs: [],
  params: {
    url: 'data:text/html,<title>dryrun-ok</title><body>hello-dryrun</body>',
    timeout_ms: 8000,
  },
};
const tmp = require('fs').mkdtempSync(require('os').tmpdir() + '/jsdryrun-');
const jobPath = tmp + '/job.json';
require('fs').writeFileSync(jobPath, JSON.stringify(job));
try {
  const out = execFileSync('node', [script, jobPath], {
    env: { ...process.env }, timeout: 30000,
  }).toString();
  const parsed = JSON.parse(out.trim());
  const row = parsed.rows && parsed.rows[0];
  const okTitle = row && row.title === 'dryrun-ok';
  const okText = row && row.evaluated && row.evaluated.text && row.evaluated.text.includes('hello-dryrun');
  const okStopped = row && ['load', 'dcl-settle', 'timeout'].includes(row.stopped_by);
  console.log('title:', okTitle, '| text:', okText, '| stopped_by:', row && row.stopped_by, '| elapsed:', row && row.elapsed_ms + 'ms');
  process.exit(okTitle && okText && okStopped ? 0 : 1);
} finally {
  require('fs').rmSync(tmp, { recursive: true, force: true });
}
