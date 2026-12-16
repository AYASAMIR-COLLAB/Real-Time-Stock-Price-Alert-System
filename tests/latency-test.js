// قياس زمن توصيل الإشعار. التشغيل من جذر المشروع: node tests/latency-test.js
// الزمن = من إضافة السعر في prices.events لحد ما الـ Notification Service تسجل "Processed"
// (يعني Laravel حفظ الإشعار والرسالة اتعمل لها ACK).
const { execFileSync } = require('node:child_process');
const { randomUUID } = require('node:crypto');

const SAMPLES = 30;
const compose = (...args) => execFileSync('docker', ['compose', ...args], { encoding: 'utf8', maxBuffer: 50e6 }).trim();
const redis = (...args) => compose('exec', '-T', 'redis', 'redis-cli', '--raw', ...args);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitFor(fn) {
  for (let i = 0; i < 60; i++) {
    const value = fn();
    if (value) return value;
    await sleep(500);
  }
  throw new Error('Timed out waiting for the system');
}

async function main() {
  compose('stop', 'price-simulator');
  try {
    const token = compose('exec', '-T', 'api', 'php', 'artisan', 'tinker',
      '--execute=echo App\\Models\\User::factory()->create()->createToken("latency")->plainTextToken;')
      .split('\n').pop().trim();
    const run = Date.now().toString(36).toUpperCase();
    const times = [];

    for (let i = 1; i <= SAMPLES; i++) {
      const symbol = `LT${run}${i}`;
      const res = await fetch('http://localhost:8000/api/alerts', {
        method: 'POST',
        headers: { Accept: 'application/json', 'Content-Type': 'application/json', Authorization: `Bearer ${token}` },
        body: JSON.stringify({ symbol, target_price: 100, direction: 'above' }),
      });
      if (res.status !== 201) throw new Error(`Create alert failed: ${res.status}`);
      const alertId = (await res.json()).data.id;
      await waitFor(() => redis('HEXISTS', `alerts:${symbol}:data`, String(alertId)) === '1');

      // الـ ID اللي Redis بيرجعه أوله وقت الإضافة بالملي ثانية
      const sent = Number(redis('XADD', 'prices.events', '*', 'event', JSON.stringify({
        event_id: randomUUID(), event_type: 'price.updated', occurred_at: new Date().toISOString(),
        version: 1, data: { symbol, current_price: '101.00' },
      })).split('-')[0]);

      const eventId = await waitFor(() => {
        const lines = redis('XREVRANGE', 'notifications.events', '+', '-', 'COUNT', '5').split('\n');
        const found = lines.filter((l) => l.startsWith('{')).map((l) => JSON.parse(l))
          .find((e) => e.data.alert_id === alertId);
        return found?.event_id;
      });

      const line = await waitFor(() => compose('logs', '-t', '--no-log-prefix', '--since', '2m', 'notification-service')
        .split('\n').find((l) => l.includes(`Processed ${eventId}`)));
      times.push(Date.parse(line.trim().split(' ')[0]) - sent);
      process.stdout.write('.');
    }

    times.sort((a, b) => a - b);
    const at = (p) => times[Math.ceil((p / 100) * times.length) - 1];
    const avg = Math.round(times.reduce((a, b) => a + b, 0) / times.length);
    console.log(`\nSamples: ${times.length} (one at a time, simulator stopped)`);
    console.log(`Latency ms: min ${times[0]} | avg ${avg} | p50 ${at(50)} | p95 ${at(95)} | max ${times.at(-1)}`);
  } finally {
    compose('start', 'price-simulator');
  }
}

main().catch((e) => { console.error(e.message); process.exitCode = 1; });
