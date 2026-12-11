<?php

declare(strict_types=1);

namespace ReliableQueue\Clock;

/** Manually advanced clock for tests and simulations. */
final class FrozenClock implements Clock
{
    public function __construct(private float $now = 1_700_000_000.0)
    {
    }

    public function now(): float
    {
        return $this->now;
    }

    public function advance(float $seconds): void
    {
        $this->now += $seconds;
    }
}
