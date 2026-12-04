<?php

$base = "http://" . (getenv("WALSY_ADDR") ?: "127.0.0.1:8123");

function send_request(string $base, string $method, string $path, array $headers = [], ?string $body = null): array {
    $lines = [];
    foreach ($headers as $name => $value) {
        $lines[] = $name . ": " . $value;
    }
    if ($body !== null) {
        $lines[] = "Content-Type: application/json";
        $lines[] = "Content-Length: " . strlen($body);
    }
    $lines[] = "Connection: close";
    $options = [
        "http" => [
            "method" => $method,
            "header" => implode("\r\n", $lines),
            "content" => $body ?? "",
            "ignore_errors" => true,
        ],
    ];
    $context = stream_context_create($options);
    $result = @file_get_contents($base . $path, false, $context);
    $status = 0;
    $parsed = [];
    foreach ($http_response_header as $line) {
        if (preg_match('#^HTTP/\S+\s+(\d+)#', $line, $matches)) {
            $status = (int) $matches[1];
        } elseif (strpos($line, ":") !== false) {
            [$name, $value] = explode(":", $line, 2);
            $parsed[strtolower(trim($name))] = trim($value);
        }
    }
    return [$status, $parsed, $result === false ? "" : $result];
}

[$status, , ] = send_request($base, "PUT", "/k/lang-php", [], json_encode(["value" => "php"]));
if (intdiv($status, 100) !== 2) {
    fwrite(STDERR, "put failed: " . $status . "\n");
    exit(1);
}

[$status, $headers, ] = send_request($base, "GET", "/k/lang-php");
if ($status !== 200) {
    fwrite(STDERR, "get failed: " . $status . "\n");
    exit(1);
}
$etag = $headers["etag"] ?? "";
if ($etag === "") {
    fwrite(STDERR, "missing etag\n");
    exit(1);
}

[$status, , ] = send_request($base, "GET", "/k/lang-php", ["If-None-Match" => $etag]);
if ($status !== 304) {
    fwrite(STDERR, "conditional get failed: " . $status . "\n");
    exit(1);
}

echo "php ok\n";
