require('dotenv').config();
const Redis = require('ioredis');
const axios = require('axios');

const redis = new Redis(process.env.REDIS_URL);
const STREAM = process.env.STREAM_NAME;
const GROUP = process.env.GROUP_NAME;
const CONSUMER = process.env.CONSUMER_NAME;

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
  const event = raw.payload ? JSON.parse(raw.payload) : raw;

  if (event.event_type !== 'alert.triggered') {
    await redis.xack(STREAM, GROUP, id); // مش بتاعنا، نعمله ACK ونعدّي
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
    }
  );

  await redis.xack(STREAM, GROUP, id); // ACK بعد النجاح بس
  console.log(`Processed ${event.event_id}`);
}

async function main() {
  await ensureGroup();
  console.log('Notification service listening...');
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