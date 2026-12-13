<?php

namespace Tests\Feature;

use App\Models\Alert;
use App\Models\Notification;
use App\Models\User;
use Illuminate\Foundation\Testing\RefreshDatabase;
use Illuminate\Support\Str;
use RuntimeException;
use Tests\TestCase;

class InternalNotificationTest extends TestCase
{
    use RefreshDatabase;

    private const INTERNAL_TOKEN = 'test-internal-service-token';

    protected function setUp(): void
    {
        parent::setUp();

        config(['services.internal.token' => self::INTERNAL_TOKEN]);
    }

    public function test_valid_request_creates_a_notification_and_triggers_the_alert(): void
    {
        $alert = $this->createAlert();

        $this->postInternalNotification($this->payloadFor($alert))
            ->assertCreated()
            ->assertJsonPath('data.alert_id', $alert->id);

        $this->assertDatabaseHas('notifications', [
            'alert_id' => $alert->id,
            'user_id' => $alert->user_id,
            'symbol' => $alert->symbol,
            'current_price' => '101.250000',
        ]);
        $this->assertDatabaseHas('alerts', [
            'id' => $alert->id,
            'status' => 'triggered',
        ]);
    }

    public function test_duplicate_request_returns_ok_without_creating_an_extra_notification(): void
    {
        $alert = $this->createAlert();
        $payload = $this->payloadFor($alert);

        $this->postInternalNotification($payload)->assertCreated();
        $this->postInternalNotification($payload)
            ->assertOk()
            ->assertJsonPath('message', 'Alert was already processed.');

        $this->assertSame(1, Notification::query()->where('alert_id', $alert->id)->count());
    }

    public function test_missing_or_invalid_internal_token_returns_unauthorized(): void
    {
        $alert = $this->createAlert();
        $payload = $this->payloadFor($alert);

        $this->postJson('/api/internal/notifications', $payload)
            ->assertUnauthorized();

        $this->postJson('/api/internal/notifications', $payload, [
            'Authorization' => 'Bearer invalid-token',
        ])->assertUnauthorized();
    }

    public function test_invalid_request_returns_unprocessable_entity(): void
    {
        $alert = $this->createAlert();
        $payload = $this->payloadFor($alert);
        $payload['direction'] = 'sideways';

        $this->postInternalNotification($payload)
            ->assertUnprocessable()
            ->assertJsonValidationErrors('direction');

        $this->assertDatabaseCount('notifications', 0);
    }

    public function test_notification_creation_failure_rolls_back_the_alert_update(): void
    {
        $alert = $this->createAlert();

        Notification::creating(function (Notification $notification) use ($alert): void {
            if ((int) $notification->alert_id === (int) $alert->id) {
                throw new RuntimeException('Simulated notification insert failure.');
            }
        });

        $this->withoutExceptionHandling();

        try {
            $this->postInternalNotification($this->payloadFor($alert));
            $this->fail('Expected notification creation to fail.');
        } catch (RuntimeException $exception) {
            $this->assertSame('Simulated notification insert failure.', $exception->getMessage());
        }

        $this->assertDatabaseHas('alerts', [
            'id' => $alert->id,
            'status' => 'active',
            'triggered_at' => null,
        ]);
        $this->assertDatabaseMissing('notifications', ['alert_id' => $alert->id]);
    }

    private function createAlert(): Alert
    {
        $user = User::factory()->create();

        return Alert::query()->create([
            'user_id' => $user->id,
            'symbol' => 'MSFT',
            'target_price' => '100.000000',
            'direction' => 'above',
            'status' => 'active',
        ]);
    }

    private function payloadFor(Alert $alert): array
    {
        return [
            'event_id' => (string) Str::uuid(),
            'alert_id' => $alert->id,
            'user_id' => $alert->user_id,
            'symbol' => $alert->symbol,
            'current_price' => '101.250000',
            'target_price' => '100.000000',
            'direction' => $alert->direction,
        ];
    }

    private function postInternalNotification(array $payload)
    {
        return $this->postJson('/api/internal/notifications', $payload, [
            'Authorization' => 'Bearer '.self::INTERNAL_TOKEN,
        ]);
    }
}
