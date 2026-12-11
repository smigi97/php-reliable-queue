<?php

declare(strict_types=1);

namespace ReliableQueue;

use Closure;

/**
 * Exponential backoff with "full jitter": delay = random(0, min(cap, base * 2^(attempt-1))).
 *
 * Without jitter, every job that failed because the same dependency went down retries at
 * the same moment and knocks it over again. Full jitter spreads them across the window.
 */
final class Backoff
{
    /** @var Closure(float, float): float */
    private Closure $random;

    /** @param (Closure(float $min, float $max): float)|null $random */
    public function __construct(
        private readonly float $baseSeconds = 1.0,
        private readonly float $capSeconds = 300.0,
        ?Closure $random = null,
    ) {
        $this->random = $random ?? static fn (float $min, float $max): float => $min + (mt_rand() / mt_getrandmax()) * ($max - $min);
    }

    public function delayFor(int $attempt): float
    {
        $ceiling = min($this->capSeconds, $this->baseSeconds * (2 ** max(0, $attempt - 1)));

        return ($this->random)(0.0, $ceiling);
    }
}
