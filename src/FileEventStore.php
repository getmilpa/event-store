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
 * Append-only JSONL log of {@see Event}s: one JSON object per line, one line per event, never
 * rewritten or truncated. Zero DB — a flat file is the entire durability story.
 *
 * `nextSeq()` and `replay()` both derive their answer from the file itself rather than from an
 * in-memory counter, on purpose: a fresh `FileEventStore` pointed at the same path — a different
 * process, a different request — must agree with every other instance about both "what happened"
 * and "what comes next", and the file is the only thing every instance shares. An instance does
 * remember where its last read ended and the last stream it replayed, but only to ask the file for
 * what was appended since: every call checks that it is still the same file, no shorter, with the
 * same last line, and reads it again from the start when it is not.
 */
final class FileEventStore implements EventStoreInterface, FirstEventInterface, ProjectedReplayInterface
{
    /** Only a completed read can be shared with the next caller. */
    private ?StreamRead $last = null;

    /**
     * @param string                      $path        path to the JSONL log, created on first append
     * @param array<string, list<string>> $internLists list fields by event type whose repeated items
     *                                                 may share memory within one stream and field
     */
    public function __construct(
        private readonly string $path,
        private readonly array $internLists = [],
    ) {
    }

    /**
     * Appends `$event` as one JSON line, under an exclusive lock so concurrent appenders cannot
     * interleave partial lines.
     */
    public function append(Event $event): void
    {
        $dir = \dirname($this->path);
        if (!is_dir($dir) && !mkdir($dir, 0775, true) && !is_dir($dir)) {
            throw new \RuntimeException("Unable to create event store directory: {$dir}");
        }

        $this->locked(LOCK_EX, static function ($handle) use ($event): void {
            $line = json_encode($event->toArray(), JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES);
            fwrite($handle, $line . "\n");
            fflush($handle);
        });
    }

    /**
     * All events belonging to `$streamId`, in ascending `seq` order.
     *
     * The last stream asked for is kept, and every later call asks the FILE what changed since:
     * the same file (device and inode), not shorter, and the last line read still the same bytes.
     * If all three hold, only the lines appended since are read, and the kept stream grows by the
     * ones that are its own; if any fails, the log is read again from the start. A long agent leg
     * asked for its own 21 MB session 28 times and held four decoded copies of it at once, ~26 MB
     * each (greenhouse evidence/1045): one shared read is the difference between fitting in PHP's
     * 128 MB and dying there.
     *
     * The same list is handed to every caller — {@see Event} is immutable, so sharing it is safe.
     *
     * @return list<Event>
     */
    public function replay(string $streamId): array
    {
        return $this->read($streamId)?->events() ?? [];
    }

    /**
     * The first event of `$type` appended to `$streamId`, read from the top of the log a line at a
     * time and no further than that event — never the whole stream (greenhouse evidence/1045 §3: the
     * check that only wanted a session's opener built all 293 MB of it and died there).
     *
     * The remembered read is left as it was: this read stops early, so it knows nothing about where
     * the log ends.
     */
    public function first(string $streamId, string $type): ?Event
    {
        return $this->locked(LOCK_SH, function ($handle) use ($streamId, $type): ?Event {
            foreach ($this->rows($handle) as $row) {
                if (($row['stream_id'] ?? null) === $streamId && ($row['type'] ?? null) === $type) {
                    return Event::fromArray($row);
                }
            }

            return null;
        });
    }

    /**
     * The next `seq` to assign, one past the highest `seq` currently in the store (across every
     * stream) — `1` for an empty or missing log.
     */
    public function nextSeq(): int
    {
        // Keep the selected stream hot while numbering across the entire log (evidence/1042, 1045).
        $this->read(null);

        return ($this->last?->maxSeq() ?? 0) + 1;
    }

    /**
     * Every distinct stream id present in the store, in the order each first appears (ascending
     * `seq` of its first event).
     *
     * @return list<string>
     */
    public function streams(): array
    {
        return $this->locked(LOCK_SH, function ($handle): array {
            $ids = [];
            foreach ($this->rows($handle) as $row) {
                $id = Event::fromArray($row)->streamId;
                // Prefix the key so PHP cannot coerce a numeric string to an integer.
                $ids[':' . $id] = $id;
            }

            return array_values($ids);
        }) ?? [];
    }

    /**
     * Every stream replayed in a single pass. Even on a shared reader this leaves the selected
     * stream's position alone, so switching to a listing never evicts it.
     *
     * @return array<string, list<Event>>
     */
    public function replayAll(): array
    {
        return $this->grouped(null);
    }

    /**
     * A single stream can reuse the complete shared read. A listing projects one row at a time,
     * retaining only the data needed by the fold.
     *
     * @return array<string, list<Event>>
     */
    public function replayWithoutPayload(string $type, ?string $streamId = null): array
    {
        if ($streamId === null) {
            return $this->grouped($type);
        }
        $events = $this->read($streamId, $type)?->events($type) ?? [];

        return $events === [] ? [] : [$streamId => $events];
    }

    /**
     * Bucket rows directly in file order. Sorting each bucket is stable, including equal sequences.
     * The local pool is dropped on return, even when decoding a later line fails.
     *
     * @return array<string, list<Event>>
     */
    private function grouped(?string $omit): array
    {
        return $this->locked(LOCK_SH, function ($handle) use ($omit): array {
            $payloads = new ReadPayloads($this->internLists);
            $streams = [];
            foreach ($this->rows($handle) as $row) {
                $event = $payloads->decode($row, $omit);
                $streams[$event->streamId][] = $event;
            }

            foreach ($streams as &$events) {
                usort($events, static fn (Event $a, Event $b): int => $a->seq <=> $b->seq);
            }
            unset($events);

            return $streams;
        }) ?? [];
    }

    /**
     * Read a stream or just advance the global sequence. Detach the previous read before scanning:
     * a failed decode must never leave a partly extended cache for another caller. A rejected
     * position restarts on the very same locked handle used to verify it.
     */
    private function read(?string $streamId, ?string $omit = null): ?StreamRead
    {
        $result = $this->locked(LOCK_SH, function ($handle) use ($streamId, $omit): StreamRead {
            $stat = fstat($handle);
            if ($this->last?->serves($streamId, $omit) && $this->last->resume($handle, $stat)) {
                $read = $this->last;
            } else {
                if ($this->last !== null && !rewind($handle)) {
                    throw new \RuntimeException("Unable to restart event store read: {$this->path}");
                }
                // Keep a complete stream only when the omitted type itself has a sharing policy.
                // A policy for another type does not make these payloads cheap to retain.
                $read = new StreamRead(
                    $stat,
                    $streamId,
                    new ReadPayloads($this->internLists),
                    ($omit !== null && ($this->internLists[$omit] ?? []) !== []) ? null : $omit,
                );
            }
            $this->last = null;
            foreach ($this->rows($handle, $read) as $row) {
                $read->accept($row);
            }

            return $read;
        });
        $this->last = $result?->complete() ? $result : null;

        return $result;
    }

    /**
     * Decode one physical line at a time. Only a reader that visits the whole tail can remember
     * the position. In particular, an early return from first() leaves the shared read untouched.
     *
     * @param resource $handle
     *
     * @return \Generator<int, array<string, mixed>>
     */
    private function rows($handle, ?StreamRead $read = null): \Generator
    {
        while (($raw = fgets($handle)) !== false) {
            $read?->advance($raw);
            $line = trim($raw);
            if ($line !== '') {
                $row = json_decode($line, true, flags: JSON_THROW_ON_ERROR);
                if (is_array($row)) {
                    yield $row;
                }
            }
        }
    }

    /**
     * Hold one lock for the entire operation, including identity checks and early returns.
     * Only append can create a missing log. The handle never escapes the callback.
     *
     * @template T
     *
     * @param \Closure(resource): T $operation
     *
     * @return T|null
     */
    private function locked(int $mode, \Closure $operation): mixed
    {
        if ($mode === LOCK_SH && !is_file($this->path)) {
            return null;
        }

        $handle = fopen($this->path, $mode === LOCK_EX ? 'a' : 'r');
        if ($handle === false) {
            throw new \RuntimeException("Unable to open event store file: {$this->path}");
        }

        try {
            if (!flock($handle, $mode)) {
                throw new \RuntimeException("Unable to lock event store file: {$this->path}");
            }

            return $operation($handle);
        } finally {
            flock($handle, LOCK_UN);
            fclose($handle);
        }
    }
}
