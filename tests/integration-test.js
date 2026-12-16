// اختبار التكامل. التشغيل من جذر المشروع: node tests/integration-test.js
const { execFileSync } = require('node:child_process');
const { randomUUID } = require('node:crypto');

const API = 'http://localhost:8000/api';
const compose = (...args) => execFileSync('docker', ['compose', ...args], { encoding: 'utf8' }).trim();
const redis = (...args) => compose('exec', '-T', 'redis', 'redis-cli', '--raw', ...args);
const sql = (q) => compose('exec', '-T', 'postgres', 'sh', '-c',
  'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$0"', q);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

let failed = 0;
function check(name, ok) {
  console.log(`${ok ? 'PASS' : 'FAIL'}  ${name}`);
  if (!ok) failed++;
}

async function waitFor(fn, seconds = 30) {
  for (let i = 0; i < seconds * 2; i++) {
    try { if (await fn()) return true; } catch {}
    await sleep(500);
  }
  return false;
}

const apiUp = () => waitFor(async () => (await fetch('http://localhost:8000/up')).ok, 60);
const count = (id) => Number(sql(`select count(*) from notifications where alert_id=${Number(id)}`));
const status = (id) => sql(`select status from alerts where id=${Number(id)}`);

function price(symbol, value) {
  redis('XADD', 'prices.events', '*', 'event', JSON.stringify({
    event_id: randomUUID(), event_type: 'price.updated',
    occurred_at: new Date().toISOString(), version: 1,
    data: { symbol, current_price: value },
  }));
}

async function createAlert(token, symbol, target_price, direction) {
  const res = await fetch(`${API}/alerts`, {
    method: 'POST',
    headers: { Accept: 'application/json', 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
    body: JSON.stringify({ symbol, target_price, direction }),
  });
  if (res.status !== 201) throw new Error(`Create alert failed: ${res.status} ${await res.text()}`);
  const { id } = (await res.json()).data;
  // استنى الـ outbox والـ Matching Engine يخزنوا التنبيه
  const stored = await waitFor(() => redis('HEXISTS', `alerts:${symbol}:data`, String(id)) === '1');
  check(`alert ${id} (${symbol} ${direction} ${target_price}) reached Matching Engine`, stored);
  return id;
}

async function main() {
  compose('stop', 'price-simulator'); // عشان الأسعار العشوائية ما تأثرش على النتيجة
  try {
    check('API is up', await apiUp());
    const out = compose('exec', '-T', 'api', 'php', 'artisan', 'tinker',
      '--execute=echo App\\Models\\User::factory()->create()->createToken("test")->plainTextToken;');
    const token = out.split('\n').pop().trim();

    const above = await createAlert(token, 'AAPL', 190, 'above');
    price('AAPL', '189.00');
    await sleep(3000);
    check('no notification below target', count(above) === 0);
    price('AAPL', '190.50');
    price('AAPL', '191.00');
    await waitFor(() => count(above) > 0);
    await sleep(2000);
    check('AAPL above: exactly one notification', count(above) === 1);
    check('AAPL alert status is triggered', status(above) === 'triggered');

    const below = await createAlert(token, 'TSLA', 240, 'below');
    price('TSLA', '239.50');
    check('TSLA below: notification created', await waitFor(() => count(below) === 1));

    const entry = redis('XREVRANGE', 'notifications.events', '+', '-', 'COUNT', '1').split('\n');
    const event = entry[entry.indexOf('event') + 1];
    redis('XADD', 'notifications.events', '*', 'event', event);
    const { event_id } = JSON.parse(event);
    check('duplicate event skipped', await waitFor(() =>
      compose('logs', 'notification-service').includes(`Duplicate ${event_id}`)));

    const down = await createAlert(token, 'MSFT', 400, 'above');
    compose('stop', 'api');
    price('MSFT', '401.00');
    await sleep(8000);
    check('Laravel down: nothing saved yet', count(down) === 0);
    compose('start', 'api');
    check('Laravel back: retry delivered the notification', await waitFor(() => count(down) === 1, 60));
  } finally {
    compose('start', 'api', 'price-simulator');
  }
  console.log(failed ? `\n${failed} test(s) failed` : '\nAll tests passed');
  process.exitCode = failed ? 1 : 0;
}

main().catch((e) => { console.error(e.message); process.exitCode = 1; });
