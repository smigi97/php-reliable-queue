<?php

declare(strict_types=1);

/** Usage: php examples/dispatch.php [count]  — pushes a mix of demo jobs. */

/** @var ReliableQueue\RedisQueue $queue */
$queue = require __DIR__ . '/bootstrap.php';

$count = (int) ($argv[1] ?? 20);
for ($i = 1; $i <= $count; $i++) {
    $type = ['thumbnail', 'webhook', 'webhook', 'invoice'][$i % 4];
    $id = $queue->push($type, ['n' => $i], uniqueKey: "{$type}:{$i}");
    echo $id === null ? "skipped duplicate {$type} #{$i}\n" : "queued {$type} #{$i} as {$id}\n";
}
