<?php

declare(strict_types=1);

/** Prints queue counts and the most recent dead jobs. */

/** @var ReliableQueue\RedisQueue $queue */
$queue = require __DIR__ . '/bootstrap.php';

echo json_encode(['stats' => $queue->stats(), 'dead' => $queue->deadJobs(10)], JSON_PRETTY_PRINT), "\n";
