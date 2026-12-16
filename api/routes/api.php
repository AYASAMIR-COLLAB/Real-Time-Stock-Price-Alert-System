<?php

use App\Http\Controllers\AlertController;
use App\Http\Controllers\InternalNotificationController;
use App\Http\Middleware\AuthenticateInternalService;
use Illuminate\Http\Request;
use Illuminate\Support\Facades\Route;

Route::get('/user', function (Request $request) {
    return $request->user();
})->middleware('auth:sanctum');

// Alert Routes
Route::middleware('auth:sanctum')->group(function () {
    Route::post('/alerts', [AlertController::class, 'store']);
});

Route::post('/internal/notifications', [InternalNotificationController::class, 'store'])
    ->middleware(AuthenticateInternalService::class);
