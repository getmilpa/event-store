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
 * A read-local pool for repeated items of explicitly selected lists. Values are decoded from
 * JSON into PHP arrays and scalars. PHP shares these by value until a caller modifies its own
 * copy. The pool owns no file handles and cannot survive the read whose events it serves.
 *
 * @internal
 */
final class ReadPayloads
{
    /** Admission is bounded in both item count and serialized bytes, including the key names. */
    private const MAX_ENTRIES = 4096;
    private const MAX_BYTES = 16 * 1024 * 1024;

    private int $entries = 0;

    private int $bytes = 0;

    /** @var array<string, array<string, array<string, mixed>>> */
    private array $items = [];

    /** Physical decoding runs before admission to the read-local pool or a projection. */
    public readonly DeltaCodec $codec;

    /**
     * @param array<string, list<string>> $fields     lists whose repeated items can share storage
     * @param array<string, list<string>> $deltaLists complete set of eligible fields for each declared type
     */
    public function __construct(private readonly array $fields, private readonly array $deltaLists = [])
    {
        $this->codec = new DeltaCodec($deltaLists);
    }

    /**
     * Decode one physical line at a time. Only a reader that visits the whole tail can remember
     * the position. In particular, an early return from first() leaves the shared read untouched.
     *
     * @param resource $handle
     *
     * @return \Generator<int, array<string, mixed>>
     */
    public function rows($handle, ?StreamRead $read = null): \Generator
    {
        while (($raw = fgets($handle)) !== false) {
            $read?->advance($raw);
            $row = $this->codec->decode($raw);
            if ($row !== null) {
                yield $row;
            }
        }
        if (!feof($handle)) {
            throw new \RuntimeException('Unable to complete event log read.');
        }
    }

    /**
     * Discover streams without keeping their bodies. A prefix prevents PHP from
     * changing numeric stream names into integer keys.
     *
     * @param resource $handle
     *
     * @return list<string>
     */
    public function ids($handle): array
    {
        $ids = [];
        foreach ($this->rows($handle) as $row) {
            $id = $this->decode($row, null)->streamId;
            $ids[':' . $id] = $id;
        }

        return array_values($ids);
    }

    /**
     * Collect one bucket per stream before a stable sort, projecting only when requested.
     *
     * @param resource $handle
     *
     * @return array<string, list<Event>>
     */
    public function listing($handle, ?string $omit): array
    {
        $streams = [];
        foreach ($this->rows($handle) as $row) {
            $event = $this->decode($row, $omit);
            $streams[$event->streamId][] = $event;
        }

        return array_map(self::ordered(...), $streams);
    }

    /**
     * Stable per-stream replay. Imports can arrive out of order or share a sequence.
     *
     * @param array<int, Event> $events
     *
     * @return list<Event>
     */
    public static function ordered(array $events): array
    {
        usort($events, static fn (Event $a, Event $b): int => $a->seq <=> $b->seq);

        return $events;
    }

    /** A cold projection retains no historical bodies for types with a delta policy. */
    public function omission(?string $type): ?string
    {
        return $type === null || isset($this->deltaLists[$type]) || empty($this->fields[$type]) ? $type : null;
    }

    /**
     * Validate the original row before any projection. An omitted field cannot turn a malformed
     * event into a valid one. Values outside the configured lists are left untouched.
     *
     * @param array<string, mixed> $row
     */
    public function decode(array $row, ?string $omit): Event
    {
        $event = self::event($row);
        if ($event->type === $omit || empty($this->fields[$event->type])) {
            return $omit === null ? $event : self::project($event, $omit);
        }

        $payload = $event->payload;
        foreach ($this->fields[$event->type] as $field) {
            $values = $payload[$field] ?? null;
            if (\is_array($values) && array_is_list($values)) {
                $payload[$field] = array_map(
                    fn (mixed $item): mixed => $this->intern($event->streamId, $field, $item),
                    $values,
                );
            }
        }

        return new Event($event->streamId, $event->type, $payload, $event->seq, $event->recordedAt);
    }

    /**
     * Check the four required fields before projection. Event::fromArray() handles the
     * optional observation, including older rows written before it existed.
     *
     * @param array<string, mixed> $row
     */
    private static function event(array $row): Event
    {
        if (!isset($row['stream_id'], $row['type'], $row['payload'], $row['seq'])
            || !\is_string($row['stream_id']) || !\is_string($row['type'])
            || !\is_array($row['payload']) || !\is_int($row['seq'])) {
            throw new \TypeError('Invalid event identity, payload or sequence.');
        }

        return Event::fromArray($row);
    }

    /** Project an already shared event without changing the object in the complete stream. */
    public static function project(Event $event, string $type): Event
    {
        return $event->type === $type
            ? new Event($event->streamId, $event->type, [], $event->seq, $event->recordedAt)
            : $event;
    }

    /**
     * A digest is only an index. A collision, a different PHP type or an exhausted budget always
     * preserves the incoming value. Existing entries remain reusable after admission stops.
     */
    private function intern(string $stream, string $field, mixed $value): mixed
    {
        if (!\is_array($value) && !\is_string($value)) {
            return $value;
        }

        $encoded = serialize($value);
        $key = hash('xxh128', $encoded, true);
        $known = $this->items[$stream][$field][$key] ?? null;
        if ($known !== null) {
            return $known === $value ? $known : $value;
        }

        $cost = \strlen($encoded) + \strlen($stream) + \strlen($field);
        if ($this->entries < self::MAX_ENTRIES && $this->bytes + $cost <= self::MAX_BYTES) {
            $this->items[$stream][$field][$key] = $value;
            $this->bytes += $cost;
            ++$this->entries;
        }

        return $value;
    }
}
