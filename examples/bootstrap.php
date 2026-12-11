<?php

declare(strict_types=1);

use ReliableQueue\RedisQueue;

require __DIR__ . '/../vendor/autoload.php';

$redis = new Redis();
$redis->connect(getenv('REDIS_HOST') ?: '127.0.0.1', (int) (getenv('REDIS_PORT') ?: 6379));

return new RedisQueue($redis, getenv('QUEUE_NAME') ?: 'demo');
