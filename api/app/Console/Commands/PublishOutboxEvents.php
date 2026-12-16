<?php

namespace App\Console\Commands;

use App\Models\OutboxEvent;
use Illuminate\Console\Command;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Redis;
use RuntimeException;
use Throwable;

class PublishOutboxEvents extends Command
{
    protected $signature = 'outbox:publish {--batch=100 : Number of pending events to inspect per batch}';

    protected $description = 'Publish pending outbox events to the alerts.events Redis Stream';

    public function handle(): int
    {
        $batchSize = max(1, (int) $this->option('batch'));
        $published = 0;
        $skipped = 0;
        $failed = 0;

        $this->info('Publishing pending outbox events to Redis Stream alerts.events.');

        try {
            // Bound this run so events created while publishing are left for the next run.
            $highestPendingId = OutboxEvent::query()
                ->where('status', 'pending')
                ->max('id');

            if ($highestPendingId !== null) {
                $lastId = 0;

                while ($lastId < (int) $highestPendingId) {
                    $eventIds = OutboxEvent::query()
                        ->where('status', 'pending')
                        ->where('id', '>', $lastId)
                        ->where('id', '<=', $highestPendingId)
                        ->orderBy('id')
                        ->limit($batchSize)
                        ->pluck('id');

                    if ($eventIds->isEmpty()) {
                        break;
                    }

                    foreach ($eventIds as $eventId) {
                        $lastId = (int) $eventId;

                        try {
                            $result = DB::transaction(function () use ($eventId): string {
                                $event = OutboxEvent::query()
                                    ->whereKey($eventId)
                                    ->lockForUpdate()
                                    ->first();

                                if ($event === null || $event->status !== 'pending') {
                                    return 'skipped';
                                }

                                $payload = json_encode($event->payload, JSON_THROW_ON_ERROR);
                                // rawCommand keeps the stream key exactly alerts.events;
                                // PhpRedis key-prefixing would otherwise rewrite the name.
                                $streamEntryId = Redis::connection()->client()->rawCommand(
                                    'XADD',
                                    'alerts.events',
                                    '*',
                                    'event',
                                    $payload,
                                );

                                if (! is_string($streamEntryId) || $streamEntryId === '') {
                                    throw new RuntimeException('Redis did not confirm the stream append.');
                                }

                                $event->status = 'published';
                                $event->published_at = now();
                                $event->save();

                                return 'published';
                            });

                            if ($result === 'published') {
                                $published++;
                            } else {
                                $skipped++;
                            }
                        } catch (Throwable $exception) {
                            report($exception);
                            $failed++;
                            $this->error("Failed to publish outbox event {$eventId}; it was not marked published. See the Laravel log for details.");
                        }
                    }
                }
            }
        } catch (Throwable $exception) {
            report($exception);
            $failed++;
            $this->error('Could not continue reading pending outbox events. See the Laravel log for details.');
        }

        $this->line("Published: {$published} | Skipped: {$skipped} | Failed: {$failed}");

        return $failed === 0 ? self::SUCCESS : self::FAILURE;
    }
}
