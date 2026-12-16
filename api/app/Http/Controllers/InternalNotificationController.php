<?php

namespace App\Http\Controllers;

use App\Models\Alert;
use App\Models\Notification;
use Illuminate\Http\JsonResponse;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\DB;

class InternalNotificationController extends Controller
{
    public function store(Request $request): JsonResponse
    {
        $validated = $request->validate([
            'event_id' => ['required', 'uuid'],
            'alert_id' => ['required', 'integer', 'min:1'],
            'user_id' => ['required', 'integer', 'min:1'],
            'symbol' => ['required', 'string', 'max:20', 'regex:/^[A-Z][A-Z0-9.-]*$/i'],
            'current_price' => ['required', 'numeric', 'gt:0', 'decimal:0,6', 'max:999999999999.999999'],
            'target_price' => ['required', 'numeric', 'gt:0', 'decimal:0,6', 'max:999999999999.999999'],
            'direction' => ['required', 'in:above,below'],
        ]);

        $result = DB::transaction(function () use ($validated): array {
            $alert = Alert::query()
                ->whereKey($validated['alert_id'])
                ->lockForUpdate()
                ->first();

            if ($alert === null) {
                return [
                    'status' => 404,
                    'message' => 'Alert not found.',
                ];
            }

            if ((int) $alert->user_id !== (int) $validated['user_id']
                || $alert->symbol !== strtoupper(trim($validated['symbol']))
                || $this->normalizePrice((string) $alert->target_price)
                    !== $this->normalizePrice((string) $validated['target_price'])
                || $alert->direction !== $validated['direction']) {
                return [
                    'status' => 409,
                    'message' => 'Notification details do not match the alert.',
                ];
            }

            $notification = Notification::query()
                ->where('alert_id', $alert->id)
                ->first();

            if ($notification !== null) {
                $this->markAlertTriggered($alert);

                return [
                    'status' => 200,
                    'message' => 'Alert was already processed.',
                    'notification' => $notification,
                ];
            }

            if (! in_array($alert->status, ['active', 'triggered'], true)) {
                return [
                    'status' => 409,
                    'message' => 'Alert is not active.',
                ];
            }

            $this->markAlertTriggered($alert);

            $notification = Notification::create([
                'event_id' => $validated['event_id'],
                'alert_id' => $alert->id,
                'user_id' => $alert->user_id,
                'symbol' => $alert->symbol,
                'current_price' => $this->normalizePrice((string) $validated['current_price']),
                'target_price' => $alert->target_price,
                'direction' => $alert->direction,
            ]);

            return [
                'status' => 201,
                'message' => 'Notification created successfully.',
                'notification' => $notification,
            ];
        });

        if ($result['status'] === 404 || $result['status'] === 409) {
            return response()->json(['message' => $result['message']], $result['status']);
        }

        return response()->json([
            'message' => $result['message'],
            'data' => $result['notification'],
        ], $result['status']);
    }

    private function markAlertTriggered(Alert $alert): void
    {
        if ($alert->status !== 'triggered' || $alert->triggered_at === null) {
            $alert->status = 'triggered';
            $alert->triggered_at ??= now();
            $alert->save();
        }
    }

    private function normalizePrice(string $price): string
    {
        [$whole, $fraction] = array_pad(explode('.', $price, 2), 2, '');
        $whole = ltrim($whole, '0') ?: '0';

        return $whole.'.'.str_pad($fraction, 6, '0');
    }
}
