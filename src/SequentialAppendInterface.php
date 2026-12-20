<?php

/**
 * This file is part of Milpa Event Store — the append-only event-log primitive of the Milpa PHP framework.
 *
 * (c) Rodrigo Vicente - TeamX Agency — https://teamx.agency <hola@teamx.agency>
 *
 * @license Apache-2.0
 *
 * @link    https://github.com/getmilpa/event-store
 */

declare(strict_types=1);

namespace Milpa\EventStore;

/**
 * Optional capability for writers that need a fresh store-wide sequence.
 * Implementations allocate and persist in one critical section. The returned
 * event includes the assigned sequence and the time recorded by the writer.
 */
interface SequentialAppendInterface extends EventStoreInterface
{
    /**
     * Append at one past the highest sequence across all streams, starting at one.
     *
     * @param array<string, mixed> $payload
     */
    public function appendNext(string $streamId, string $type, array $payload): Event;
}
