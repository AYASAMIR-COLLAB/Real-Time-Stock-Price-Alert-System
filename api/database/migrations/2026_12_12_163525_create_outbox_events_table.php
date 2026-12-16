
<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('outbox_events', function (Blueprint $table) {
            $table->id();

            $table->uuid('event_id')->unique();

            $table->string('event_type', 100);

            $table->jsonb('payload');

            $table->string('status', 20)->default('pending');

            $table->timestamp('created_at')->useCurrent();

            $table->timestamp('published_at')->nullable();

            $table->index(['status', 'created_at']);
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('outbox_events');
    }
};
