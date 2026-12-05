<?php

// framework-shaped-only: NOT executed locally (Laravel framework unavailable).
use Illuminate\Support\Facades\Http;
use Illuminate\Support\Facades\Route;

Route::get('/cache-check', function () {
    $addr = env('WALSY_ADDR', '127.0.0.1:8123');
    $url = "http://{$addr}/k/lang-laravel";

    $put = Http::put($url, ['value' => 'laravel']);
    if (! $put->successful()) {
        abort(500, 'put failed: ' . $put->status());
    }

    $get = Http::get($url);
    if ($get->status() !== 200) {
        abort(500, 'get failed: ' . $get->status());
    }

    $etag = $get->header('ETag');
    if (! $etag) {
        abort(500, 'missing etag');
    }

    $cond = Http::withHeaders(['If-None-Match' => $etag])->get($url);
    if ($cond->status() !== 304) {
        abort(500, 'conditional get failed: ' . $cond->status());
    }

    echo "laravel ok\n";
});
