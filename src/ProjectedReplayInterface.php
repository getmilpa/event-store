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
 * Optional read for folds that depend on an event's position but have no use for its payload.
 * The complete replay contract stays on {@see EventStoreInterface}. Stores without this capability
 * can still feed a fold by replaying the original events.
 */
interface ProjectedReplayInterface
{
    /**
     * Replay all streams, or just the selected one, replacing the payload of every event of the
     * specified type with an empty array. Preserve stream, type, sequence, timestamp and tie order.
     * An unknown stream yields the empty map. A projection is never a source for a full replay.
     *
     * @return array<string, list<Event>>
     */
    public function replayWithoutPayload(string $type, ?string $streamId = null): array;
}
