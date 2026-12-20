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
        if ($type === null || isset($this->deltaLists[$type])) {
            return $type;
        }

        return ($this->fields[$type] ?? []) === [] ? $type : null;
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
        if ($event->type === $omit) {
            return self::project($event, $omit);
        }
        $fields = $this->fields[$event->type] ?? [];
        if ($fields === []) {
            return $event;
        }

        $payload = $event->payload;
        foreach ($fields as $field) {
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
        if (!\is_string($row['stream_id'] ?? null) || !\is_string($row['type'] ?? null)
            || !\is_array($row['payload'] ?? null) || !\is_int($row['seq'] ?? null)) {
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
