// اختبار الحمل. التشغيل من جذر المشروع: node tests/load-test.js
// لكل معدل: الـ Simulator بيبعت أسعار دقيقة، وفي نفسها بنعمل تنبيهات بتتحقق على طول.
const { execFileSync } = require('node:child_process');

const RATES = [2000, 5000];   // تحديث سعر في الثانية
const DURATION = 60;          // ثانية لكل معدل
const ALERTS = 300;           // عدد التنبيهات لكل معدل

const run = (args, env) => execFileSync('docker', ['compose', ...args],
  { encoding: 'utf8', maxBuffer: 100e6, env: { ...process.env, ...env }, stdio: ['ignore', 'pipe', 'pipe'] }).trim();
const redis = (...args) => run(['exec', '-T', 'redis', 'redis-cli', '--raw', ...args]);
const sql = (q) => run(['exec', '-T', 'postgres', 'sh', '-c', 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$0"', q]);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// أرقام الـ consumer group بتاعت الأسعار (entries-read و lag)
function priceGroup() {
  const out = redis('XINFO', 'GROUPS', 'prices.events').split('\n');
  const get = (k) => Number(out[out.indexOf(k) + 1]);
  return { read: get('entries-read'), lag: get('lag') };
}

const percentile = (sorted, p) => sorted[Math.max(0, Math.ceil((p / 100) * sorted.length) - 1)];

async function testRate(rate, token) {
  console.log(`\n=== ${rate} updates/sec ===`);
  run(['stop', 'price-simulator']);
  await sleep(2000);
  const startId = `${Date.now()}`;
  const before = priceGroup();
  const started = Date.now();
  run(['up', '-d', '--no-deps', '--force-recreate', 'price-simulator'], { UPDATES_PER_SECOND: String(rate) });

  // تنبيهات على رموز الـ Simulator بسعر 1، فبتتحقق مع أول تحديث للرمز
  const ids = [];
  const offset = rate === RATES[0] ? 0 : ALERTS;
  for (let i = 1; i <= ALERTS; i++) {
    const res = await fetch('http://localhost:8000/api/alerts', {
      method: 'POST',
      headers: { Accept: 'application/json', 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
      body: JSON.stringify({ symbol: `SIM${String(offset + i).padStart(4, '0')}`, target_price: 1, direction: 'above' }),
    });
    if (res.status !== 201) throw new Error(`Create alert failed: ${res.status}`);
    ids.push((await res.json()).data.id);
  }
  console.log(`${ALERTS} alerts created, running...`);

  let maxLag = 0;
  while (Date.now() - started < DURATION * 1000) {
    maxLag = Math.max(maxLag, priceGroup().lag);
    await sleep(2000);
  }
  run(['stop', 'price-simulator']);
  const seconds = (Date.now() - started) / 1000;
  await sleep(5000);
  const after = priceGroup();

  const list = ids.join(',');
  const delivered = () => Number(sql(`select count(*) from notifications where alert_id in (${list})`));
  for (let i = 0; i < 90 && delivered() < ALERTS; i++) await sleep(2000);
  await sleep(2000);

  // الزمن من نشر التنبيه في notifications.events لحد "Processed"
  const published = new Map();
  const stream = redis('XRANGE', 'notifications.events', startId, '+').split('\n');
  let id;
  for (const line of stream) {
    if (/^\d+-\d+$/.test(line)) id = line;
    else if (line.startsWith('{')) published.set(JSON.parse(line).event_id, Number(id.split('-')[0]));
  }
  const times = [];
  for (const line of run(['logs', '-t', '--no-log-prefix', 'notification-service']).split('\n')) {
    const m = line.match(/^(\S+) Processed (\S+)/);
    if (m && published.has(m[2])) times.push(Date.parse(m[1]) - published.get(m[2]));
  }
  times.sort((a, b) => a - b);

  return {
    'target updates/sec': rate,
    'processed updates/sec': Math.round((after.read - before.read) / seconds),
    'max lag': maxLag,
    'final lag': after.lag,
    'notifications': `${delivered()}/${ALERTS}`,
    'delivery p50 ms': percentile(times, 50),
    'delivery p95 ms': percentile(times, 95),
    'delivery max ms': times.at(-1),
    'dead letters': Number(redis('XLEN', 'notifications.dead')),
  };
}

async function main() {
  const token = run(['exec', '-T', 'api', 'php', 'artisan', 'tinker',
    '--execute=echo App\\Models\\User::factory()->create()->createToken("load")->plainTextToken;']).split('\n').pop().trim();
  const results = [];
  try {
    for (const rate of RATES) results.push(await testRate(rate, token));
  } finally {
    run(['stop', 'price-simulator']);
    // تقليل حجم الـ stream عشان الذاكرة والقرص ما يتملوش
    redis('XTRIM', 'prices.events', 'MAXLEN', '10000');
  }
  console.log('\n===== Load Test Results =====');
  for (const r of results) console.log(JSON.stringify(r));
}

main().catch((e) => { console.error(e.message); process.exitCode = 1; });
