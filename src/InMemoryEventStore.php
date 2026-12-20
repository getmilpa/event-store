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
 * Array-backed {@see EventStoreInterface}: same append/replay/nextSeq contract as
 * {@see FileEventStore}, kept entirely in process memory. For tests and zero-file consumers —
 * nothing is written to disk and nothing survives past the instance's lifetime.
 */
final class InMemoryEventStore implements SequentialAppendInterface, FirstEventInterface
{
    /** @var list<Event> */
    private array $events = [];

    private int $maximum = 0;

    /**
     * Appends `$event` to the in-memory log. Events are never mutated or removed once appended.
     */
    public function append(Event $event): void
    {
        $this->events[] = $event;
        $this->maximum = max($this->maximum, $event->seq);
    }

    /** {@inheritDoc} */
    public function appendNext(string $streamId, string $type, array $payload): Event
    {
        $event = new Event($streamId, $type, $payload, $this->nextSeq());
        $this->append($event);

        return $event;
    }

    /**
     * All events belonging to `$streamId`, in ascending `seq` order.
     *
     * @return list<Event>
     */
    public function replay(string $streamId): array
    {
        return ReadPayloads::ordered(array_filter(
            $this->events,
            static fn (Event $event): bool => $event->streamId === $streamId,
        ));
    }

    /**
     * The first event of `$type` appended to `$streamId`, or `null` when the stream holds none.
     */
    public function first(string $streamId, string $type): ?Event
    {
        foreach ($this->events as $event) {
            if ($event->streamId === $streamId && $event->type === $type) {
                return $event;
            }
        }

        return null;
    }

    /**
     * The next `seq` to assign, one past the highest `seq` currently in the store (across every
     * stream) — `1` for an empty store.
     */
    public function nextSeq(): int
    {
        return $this->maximum + 1;
    }

    /**
     * Every distinct stream id present in the store, in the order each first appears (ascending
     * `seq` of its first event).
     *
     * @return list<string>
     */
    public function streams(): array
    {
        return array_values(array_unique(array_column($this->events, 'streamId')));
    }

    /**
     * Every stream replayed in a single pass — see {@see EventStoreInterface::replayAll()}.
     *
     * @return array<string, list<Event>>
     */
    public function replayAll(): array
    {
        $byStream = [];
        foreach ($this->events as $event) {
            $byStream[$event->streamId][] = $event;
        }

        return array_map(ReadPayloads::ordered(...), $byStream);
    }
}
