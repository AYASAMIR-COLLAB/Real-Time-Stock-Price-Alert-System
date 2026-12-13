<?php

namespace App\Http\Controllers;

use App\Models\Alert;
use App\Models\OutboxEvent;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\DB;
use Illuminate\Support\Str;

class AlertController extends Controller
{
    public function store(Request $request)
    {
        $validated = $request->validate([
            'symbol' => ['required', 'string', 'max:20', 'regex:/^[A-Z][A-Z0-9.-]*$/i'],
            'target_price' => ['required', 'numeric', 'gt:0', 'decimal:0,6'],
            'direction' => ['required', 'in:above,below'],
        ]);

        $symbol = strtoupper(trim($validated['symbol']));

        $priceParts = explode('.', (string) $validated['target_price'], 2);
        $targetPrice = $priceParts[0] . '.' .
            str_pad($priceParts[1] ?? '', 6, '0');

        $alert = DB::transaction(function () use (
            $request,
            $symbol,
            $targetPrice,
            $validated
        ) {
            $alert = Alert::create([
                'user_id' => $request->user()->id,
                'symbol' => $symbol,
                'target_price' => $targetPrice,
                'direction' => $validated['direction'],
                'status' => 'active',
            ]);

            $eventId = (string) Str::uuid();

            $event = [
                'event_id' => $eventId,
                'event_type' => 'alert.created',
                'occurred_at' => now('UTC')->toISOString(),
                'version' => 1,
                'data' => [
                    'alert_id' => $alert->id,
                    'user_id' => $alert->user_id,
                    'symbol' => $alert->symbol,
                    'target_price' => $targetPrice,
                    'direction' => $alert->direction,
                ],
            ];

            OutboxEvent::create([
                'event_id' => $eventId,
                'event_type' => 'alert.created',
                'payload' => $event,
                'status' => 'pending',
            ]);

            return $alert;
        });

        return response()->json([
            'message' => 'Alert created successfully.',
            'data' => $alert,
        ], 201);
    }
}
