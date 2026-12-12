import { readFileSync } from 'fs';
const f = readFileSync('app.js', 'utf8');
const checks = {
  'checkBasicAuth function':    f.includes('function checkBasicAuth'),
  'WWW-Authenticate header':    f.includes('WWW-Authenticate'),
  'Basic scheme in io.use':     f.includes("header.startsWith('Basic ')"),
  'no x-panel-password header': !f.includes('x-panel-password'),
  'no fetch patch':             !f.includes('window.fetch = function'),
  'no getCookie helper':        !f.includes('function getCookie'),
  'no cookie parsing mw':       !f.includes("parseCookie(req.headers.cookie"),
  'no /api/login route':        !f.includes("app.post('/api/login'"),
  'no /login route':            !f.includes("app.get('/login'"),
};
let ok = true;
for (const [k, v] of Object.entries(checks)) {
  console.log((v ? '✅' : '❌'), k);
  if (!v) ok = false;
}
const mw = (f.match(/app\.use\(\(req, res, next\)/g) || []).length;
console.log(mw === 1 ? '✅' : '❌', `auth middleware count = ${mw} (must be 1)`);
if (mw !== 1) ok = false;
console.log(ok ? '\n✅ ALL CHECKS PASSED — run: node app.js' : '\n❌ FIX THE MARKED ITEMS');