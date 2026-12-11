<?php

declare(strict_types=1);

namespace ReliableQueue\Tests\Unit;

use PHPUnit\Framework\TestCase;
use ReliableQueue\Backoff;

final class BackoffTest extends TestCase
{
    public function testCeilingDoublesPerAttemptUntilCap(): void
    {
        $upper = new Backoff(1.0, 30.0, static fn (float $min, float $max) => $max);

        self::assertSame([1.0, 2.0, 4.0, 8.0, 16.0, 30.0, 30.0], array_map($upper->delayFor(...), range(1, 7)));
    }

    public function testJitterStaysWithinWindow(): void
    {
        $backoff = new Backoff(2.0, 60.0);

        for ($i = 0; $i < 500; $i++) {
            $delay = $backoff->delayFor(4);
            self::assertGreaterThanOrEqual(0.0, $delay);
            self::assertLessThanOrEqual(16.0, $delay);
        }
    }
}
