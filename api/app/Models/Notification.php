<?php

namespace App\Models;

use Illuminate\Database\Eloquent\Model;
use Illuminate\Database\Eloquent\Relations\BelongsTo;

class Notification extends Model
{
    protected $fillable = [
        'event_id',
        'alert_id',
        'user_id',
        'symbol',
        'current_price',
        'target_price',
        'direction',
    ];

    protected function casts(): array
    {
        return [
            'current_price' => 'decimal:6',
            'target_price' => 'decimal:6',
        ];
    }

    public function alert(): BelongsTo
    {
        return $this->belongsTo(Alert::class);
    }

    public function user(): BelongsTo
    {
        return $this->belongsTo(User::class);
    }
}
