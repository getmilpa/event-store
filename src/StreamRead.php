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
 * The one stream shared by a file reader, together with the exact end of the read that built it.
 * Numbering alone may remember a position without keeping events. A later request for a stream
 * must then start at the top: even the very first line could have belonged to that stream.
 *
 * @internal
 */
final class StreamRead
{
    private int $offset = 0;

    /** @var non-negative-int */
    private int $lastLength = 0;

    private ?string $lastHash = '';

    private int $maxSeq = 0;

    /** @var list<Event> */
    private array $events = [];

    private bool $ordered = true;

    /**
     * The identity comes from the locked handle itself. A failed stat cannot certify a later read.
     *
     * @param array{dev: int, ino: int, size: int}|false $stat
     */
    public function __construct(
        private readonly array|false $stat,
        private readonly ?string $streamId,
        public readonly ReadPayloads $payloads,
        private readonly ?string $omitted,
    ) {
    }

    /**
     * Numbering can extend any read. A projected stream only serves that same projection.
     * Full streams can also serve projections without changing the cached events.
     */
    public function serves(?string $streamId, ?string $omit): bool
    {
        return $streamId === null || (
            $streamId === $this->streamId && ($this->omitted === null || $this->omitted === $omit)
        );
    }

    /**
     * On success the handle is positioned just after the last verified byte. Even a same-size
     * rewrite can invalidate a position, so verify the last line before accepting an empty tail.
     *
     * @param resource                                   $handle
     * @param array{dev: int, ino: int, size: int}|false $stat
     */
    public function resume($handle, array|false $stat): bool
    {
        if (!$stat || !$this->stat || $stat['size'] < $this->offset
            || $stat['dev'] !== $this->stat['dev'] || $stat['ino'] !== $this->stat['ino']) {
            return false;
        }

        // A wrapper may return less than a whole line in one fread, even before EOF.
        $hash = hash_init('xxh128');

        return $this->lastLength === 0 || (
            fseek($handle, $this->offset - $this->lastLength) === 0
            && hash_update_stream($hash, $handle, $this->lastLength) === $this->lastLength
            && hash_final($hash) === $this->lastHash
        );
    }

    /**
     * Capture the immutable start and fingerprint of the line that admitted this tail.
     * An empty tail is complete at the locked check and needs no second read.
     *
     * @return array{int, string|null}|null
     */
    public function anchor(int $end): ?array
    {
        return $this->lastLength > 0 && $end > $this->offset
            ? [$this->offset - $this->lastLength, $this->lastHash]
            : null;
    }

    /**
     * An append can build on this state only if there is no unread tail.
     *
     * @param resource                             $handle
     * @param array{dev: int, ino: int, size: int} $stat
     */
    public function atEnd($handle, array $stat): bool
    {
        return $this->complete() && $stat['size'] === $this->offset && $this->resume($handle, $stat);
    }

    /** Every physical line advances the position, including blank lines and unrelated streams. */
    public function advance(string $raw): void
    {
        $this->lastLength = \strlen($raw);
        $this->offset += $this->lastLength;
        $this->lastHash = str_ends_with($raw, "\n") ? hash('xxh128', $raw) : null;
    }

    /** A decodable last line without its newline can be returned but can never anchor a later read. */
    public function complete(): bool
    {
        return $this->lastHash !== null;
    }

    /**
     * Number across all streams, constructing events only for the requested one. Already ordered
     * appends cost no sort. Writers can number and append in different orders under contention.
     *
     * @param array<string, mixed> $row
     */
    public function accept(array $row): void
    {
        $this->maxSeq = max($this->maxSeq, (int) ($row['seq'] ?? 0));
        if ($this->streamId !== null && ($row['stream_id'] ?? null) === $this->streamId) {
            $event = $this->payloads->decode($row, $this->omitted);
            $this->ordered = $this->ordered && $event->seq >= ($this->events[\count($this->events) - 1]->seq ?? \PHP_INT_MIN);
            $this->events[] = $event;
        }
    }

    /** The highest sequence number seen since the beginning of this read. */
    public function maxSeq(): int
    {
        return $this->maxSeq;
    }

    /**
     * The stream in sequence order. Stable sorting preserves append order for ties.
     *
     * @return list<Event>
     */
    public function events(?string $omit = null): array
    {
        if (!$this->ordered) {
            $this->events = ReadPayloads::ordered($this->events);
            $this->ordered = true;
        }

        return $omit !== null && $this->omitted === null
            ? array_map(static fn (Event $event): Event => ReadPayloads::project($event, $omit), $this->events)
            : $this->events;
    }
}
