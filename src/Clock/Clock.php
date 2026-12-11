<?php

declare(strict_types=1);

namespace ReliableQueue\Clock;

interface Clock
{
    /** Unix time in seconds, with sub-second precision. */
    public function now(): float;
}
