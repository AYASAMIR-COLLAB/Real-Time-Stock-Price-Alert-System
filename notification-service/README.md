# Notification Service

خدمة Node.js بتسمع على Redis Stream وتبلّغ Laravel لما تنبيه سعر يتحقق.

## بتعمل إيه؟

1. بتقرا أحداث `alert.triggered` من الـ stream `notifications.events` (الحدث JSON جوه حقل `event`).
2. بتبعت الحدث لـ Laravel على `POST /api/internal/notifications` مع Bearer token.
3. لو Laravel رد بنجاح (2xx) بتعمل `XACK`. لو فشل ما بتعملش ACK.
4. **Idempotency:** لو نفس `event_id` وصل تاني بتعمله ACK وتتخطاه.
5. **Retry:** الرسائل المعلّقة بتتعاد كل 5 ثواني، وبعد 5 محاولات فاشلة بتتنقل لـ `notifications.dead`.

## المتغيرات

| المتغير | الوصف |
|---|---|
| `REDIS_URL` | عنوان Redis |
| `STREAM_NAME` | اسم الـ stream (`notifications.events`) |
| `GROUP_NAME` | اسم الـ consumer group |
| `CONSUMER_NAME` | اسم الـ consumer |
| `LARAVEL_URL` | عنوان الـ Internal Endpoint |
| `INTERNAL_TOKEN` | الـ token (لازم يطابق `INTERNAL_SERVICE_TOKEN` في Laravel) |
| `MAX_RETRIES` | عدد المحاولات قبل Dead Letter (الافتراضي 5) |

## التشغيل

```
npm install
node src/index.js
```

أو عن طريق `docker compose up --build` من جذر المشروع.