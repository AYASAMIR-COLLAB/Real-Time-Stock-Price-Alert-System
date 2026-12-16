require('dotenv').config();
const Redis = require('ioredis');
const axios = require('axios');

const redis = new Redis(process.env.REDIS_URL);
const STREAM = process.env.STREAM_NAME;
const GROUP = process.env.GROUP_NAME;
const CONSUMER = process.env.CONSUMER_NAME;
const DEAD_STREAM = process.env.DEAD_STREAM || 'notifications.dead';
const MAX_RETRIES = Number(process.env.MAX_RETRIES || 5);
const RETRY_IDLE_MS = Number(process.env.RETRY_IDLE_MS || 10000);
const RETRY_INTERVAL_MS = Number(process.env.RETRY_INTERVAL_MS || 5000);

async function ensureGroup() {
  try {
    await redis.xgroup('CREATE', STREAM, GROUP, '0', 'MKSTREAM');
    console.log('Consumer group created');
  } catch (err) {
    if (!String(err.message).includes('BUSYGROUP')) throw err;
  }
}

// الرسالة في Redis جاية كحقول: [key, value, key, value, ...]
function parseFields(fields) {
  const obj = {};
  for (let i = 0; i < fields.length; i += 2) obj[fields[i]] = fields[i + 1];
  return obj;
}

async function handleMessage(id, fields) {
  const raw = parseFields(fields);
  // نفترض إن الحدث كله جوه حقل payload كـ JSON (محتاج تأكيد من الفريق)
  const event = raw.event ? JSON.parse(raw.event) : raw.payload ? JSON.parse(raw.payload) : raw;

  if (event.event_type !== 'alert.triggered') {
    await redis.xack(STREAM, GROUP, id); // مش بتاعنا، نعمله ACK ونعدّي
    return;
  }
  const doneKey = `processed:${event.event_id}`;
  if (await redis.exists(doneKey)) {
    await redis.xack(STREAM, GROUP, id);
    console.log(`Duplicate ${event.event_id}, skipped`);
    return;
  }

  await axios.post(
    process.env.LARAVEL_URL,
    {
      event_id: event.event_id,
      alert_id: event.data.alert_id,
      user_id: event.data.user_id,
      symbol: event.data.symbol,
      current_price: event.data.current_price,
      target_price: event.data.target_price,
      direction: event.data.direction,
    },
    {
      headers: { Authorization: `Bearer ${process.env.INTERNAL_TOKEN}` },
      timeout: 5000,
      // 2xx نجاح، و409 (مكررة) كمان نعتبرها نجاح
      validateStatus: (s) => (s >= 200 && s < 300) || s === 409,
    }
  );

  await redis.set(doneKey, '1', 'EX', 86400);
  await redis.xack(STREAM, GROUP, id); // ACK بعد النجاح بس
  console.log(`Processed ${event.event_id}`);
}

// نقل الرسالة اللي فشلت كتير لـ Dead Letter
async function moveToDead(id, reason) {
  const entries = await redis.xrange(STREAM, id, id);
  if (entries.length > 0) {
    const [, fields] = entries[0];
    await redis.xadd(DEAD_STREAM, '*', ...fields, 'original_id', id, 'reason', reason);
  }
  await redis.xack(STREAM, GROUP, id);
  console.error(`Moved ${id} to ${DEAD_STREAM}: ${reason}`);
}

// إعادة محاولة الرسائل المعلّقة
let retrying = false;
async function retryPending() {
  if (retrying) return;
  retrying = true;
  try {
    const pending = await redis.xpending(
      STREAM, GROUP, 'IDLE', RETRY_IDLE_MS, '-', '+', 20
    );
    for (const [id, , , deliveryCount] of pending) {
      if (deliveryCount >= MAX_RETRIES) {
        await moveToDead(id, `failed ${deliveryCount} times`);
        continue;
      }
      const claimed = await redis.xclaim(STREAM, GROUP, CONSUMER, RETRY_IDLE_MS, id);
      for (const msg of claimed) {
        if (!msg) continue;
        const [mid, fields] = msg;
        try {
          console.log(`Retrying ${mid} (attempt ${deliveryCount + 1})`);
          await handleMessage(mid, fields);
        } catch (err) {
          console.error(`Retry failed ${mid}, no ACK:`, err.message);
        }
      }
    }
  } catch (err) {
    console.error('Retry loop error:', err.message);
  } finally {
    retrying = false;
  }
}

async function main() {
  await ensureGroup();
  console.log('Notification service listening...');
  setInterval(retryPending, RETRY_INTERVAL_MS);

  while (true) {
    try {
      const res = await redis.xreadgroup(
        'GROUP', GROUP, CONSUMER,
        'COUNT', 10, 'BLOCK', 5000,
        'STREAMS', STREAM, '>'
      );
      if (!res) continue;
      for (const [, messages] of res) {
        for (const [id, fields] of messages) {
          try {
            await handleMessage(id, fields);
          } catch (err) {
            console.error(`Failed ${id}, no ACK:`, err.message);
          }
        }
      }
    } catch (err) {
      console.error('Loop error:', err.message);
      await new Promise((r) => setTimeout(r, 2000));
    }
  }
}

main();