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

        $delays = array_map(static fn () => $backoff->delayFor(4), range(1, 500));

        self::assertGreaterThanOrEqual(0.0, min($delays));
        self::assertLessThanOrEqual(16.0, max($delays));
        self::assertGreaterThan(1, count(array_unique($delays)), 'delays should be spread, not constant');
    }
}
