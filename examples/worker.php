<?php

declare(strict_types=1);

/**
 * Demo worker. The handlers fake work with sleeps and random failures so that retries,
 * backoff and the dead-letter queue are visible in the log. Logs are JSON lines.
 */

use ReliableQueue\Backoff;
use ReliableQueue\Job;
use ReliableQueue\PermanentFailure;
use ReliableQueue\Worker;

/** @var ReliableQueue\RedisQueue $queue */
$queue = require __DIR__ . '/bootstrap.php';

$worker = new Worker(
    $queue,
    maxAttempts: 4,
    leaseSeconds: 30,
    backoff: new Backoff(baseSeconds: 0.5, capSeconds: 10),
    idleSleepSeconds: 0.5,
    log: static function (string $event, array $context): void {
        echo json_encode(['ts' => date('c'), 'pid' => getmypid(), 'event' => $event] + $context), "\n";
    },
);

$worker
    ->on('thumbnail', static fn (Job $job) => usleep(100_000))
    ->on('webhook', static function (Job $job): void {
        usleep(50_000);
        if (random_int(1, 100) <= 50) {
            throw new RuntimeException('Receiver answered HTTP 503');
        }
    })
    ->on('invoice', static function (Job $job): void {
        if ($job->payload['n'] % 7 === 0) {
            throw new PermanentFailure('Customer has no billing address');
        }
    });

$worker->listenForSignals();
$worker->run(maxJobs: (int) (getenv('MAX_JOBS') ?: 1000));
