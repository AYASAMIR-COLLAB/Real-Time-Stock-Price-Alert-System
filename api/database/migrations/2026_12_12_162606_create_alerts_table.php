
<?php

use Illuminate\Database\Migrations\Migration;
use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;

return new class extends Migration
{
    public function up(): void
    {
        Schema::create('alerts', function (Blueprint $table) {
            $table->id();

            $table->foreignId('user_id')
                ->constrained('users')
                ->cascadeOnDelete();

            $table->string('symbol', 20);

            $table->decimal('target_price', 18, 6);

            $table->string('direction', 10);

            $table->string('status', 20)->default('active');

            $table->timestamp('triggered_at')->nullable();

            $table->timestamps();

            $table->index(['symbol', 'status']);
        });
    }

    public function down(): void
    {
        Schema::dropIfExists('alerts');
    }
};
