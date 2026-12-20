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
final class FileEventStore implements SequentialAppendInterface, FirstEventInterface, ProjectedReplayInterface
{
    /** Only a completed read can be shared with the next caller. */
    private ?StreamRead $last = null;

    /**
     * @param string                      $path        path to the JSONL log, created on first append
     * @param array<string, list<string>> $internLists list fields by event type whose repeated items
     *                                                 may share memory within one stream and field
     * @param array<string, list<string>> $deltaLists  eligible list fields by type for v2 records
     * @param bool                        $writeV2     opt in to v2 writes, independently of dual reading
     */
    public function __construct(
        private readonly string $path,
        private readonly array $internLists = [],
        private readonly array $deltaLists = [],
        private readonly bool $writeV2 = false,
    ) {
    }

    /**
     * Appends `$event` as one JSON line, under an exclusive lock so concurrent appenders cannot
     * interleave partial lines.
     */
    public function append(Event $event): void
    {
        $this->write($event);
    }

    /** {@inheritDoc} */
    public function appendNext(string $streamId, string $type, array $payload): Event
    {
        return $this->write(static fn (int $seq): Event => new Event($streamId, $type, $payload, $seq));
    }

    /**
     * Imported events keep their numbers. For a new event, catch up on the same
     * locked handle that will append and flush the row. A shared-lock nextSeq()
     * followed by a separate append would leave a gap for a competing writer.
     *
     * @param Event|\Closure(int): Event $entry
     */
    private function write(Event|\Closure $entry): Event
    {
        $dir = \dirname($this->path);
        if (!is_dir($dir) && !@mkdir($dir, 0o775, true) && !is_dir($dir)) {
            throw new \RuntimeException("Unable to create event store directory: {$dir}");
        }

        $writer = new DeltaWriter($this->deltaLists, $this->writeV2);
        return $this->locked(LOCK_EX, function ($handle) use ($writer, $entry): Event {
            $read = $this->last;
            if ($entry instanceof \Closure) {
                if (!rewind($handle)) {
                    throw new \RuntimeException("Unable to read the locked event store: {$this->path}");
                }
                $read = $this->scan($handle, null, null);
                $entry = $entry($read->maxSeq() + 1);
            }
            $this->last = null;
            $this->last = $writer->append($handle, $entry, $read);

            return $entry;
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
            $reader = new ReadPayloads([], $this->deltaLists);
            foreach ($this->rows($handle, $reader->codec) as $row) {
                if (($row['stream_id'] ?? null) === $streamId && ($row['type'] ?? null) === $type) {
                    return $reader->decode($row, null);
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
        return ($this->read(null)?->maxSeq() ?? 0) + 1;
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
            $reader = new ReadPayloads([], $this->deltaLists);
            foreach ($this->rows($handle, $reader->codec) as $row) {
                $id = $reader->decode($row, null)->streamId;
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
            $payloads = new ReadPayloads($this->internLists, $this->deltaLists);
            $streams = [];
            foreach ($this->rows($handle, $payloads->codec) as $row) {
                $event = $payloads->decode($row, $omit);
                $streams[$event->streamId][] = $event;
            }

            return array_map(ReadPayloads::ordered(...), $streams);
        }) ?? [];
    }

    /**
     * Read a stream or just advance the global sequence. Detach the previous read before scanning:
     * a failed decode must never leave a partly extended cache for another caller. A rejected
     * position restarts on the very same locked handle used to verify it.
     */
    private function read(?string $streamId, ?string $omit = null): ?StreamRead
    {
        return $this->locked(LOCK_SH, fn ($handle): StreamRead => $this->scan($handle, $streamId, $omit));
    }

    /**
     * Advance the cursor under the caller's lock, including events from other streams.
     *
     * @param resource $handle
     */
    private function scan($handle, ?string $streamId, ?string $omit): StreamRead
    {
        $stat = fstat($handle);
        $read = $this->last;
        $this->last = null;
        if (!$read?->serves($streamId, $omit) || !$read->resume($handle, $stat)) {
            if ($read !== null && !rewind($handle)) {
                throw new \RuntimeException("Unable to restart event store read: {$this->path}");
            }
            $payloads = new ReadPayloads($this->internLists, $this->deltaLists);
            $read = new StreamRead($stat, $streamId, $payloads, $payloads->omission($omit));
        }
        foreach ($this->rows($handle, $read->payloads->codec, $read) as $row) {
            $read->accept($row);
        }
        $this->last = $read->complete() ? $read : null;

        return $read;
    }

    /**
     * Decode one physical line at a time. Only a reader that visits the whole tail can remember
     * the position. In particular, an early return from first() leaves the shared read untouched.
     *
     * @param resource $handle
     *
     * @return \Generator<int, array<string, mixed>>
     */
    private function rows($handle, DeltaCodec $codec, ?StreamRead $read = null): \Generator
    {
        while (($raw = fgets($handle)) !== false) {
            $read?->advance($raw);
            $row = $codec->decode($raw);
            if ($row !== null) {
                yield $row;
            }
        }
        if (!feof($handle)) {
            throw new \RuntimeException('Unable to complete event log read.');
        }
    }

    /**
     * Hold one lock for the entire operation, including identity checks and early returns.
     * Only append can create a missing log. The handle never escapes the callback.
     *
     * @template T
     *
     * @param \LOCK_SH|\LOCK_EX     $mode
     * @param \Closure(resource): T $operation
     *
     * @return ($mode is \LOCK_EX ? T : T|null)
     */
    private function locked(int $mode, \Closure $operation): mixed
    {
        if ($mode === LOCK_SH && !is_file($this->path)) {
            $this->last = null;

            return null;
        }

        $handle = fopen($this->path, $mode === LOCK_EX ? 'a+' : 'r');
        if ($handle === false) {
            $this->last = null;

            throw new \RuntimeException("Unable to open event store file: {$this->path}");
        }

        try {
            if (!flock($handle, $mode)) {
                throw new \RuntimeException("Unable to lock event store file: {$this->path}");
            }

            return $operation($handle);
        } catch (\Throwable $error) {
            $this->last = null;

            throw $error;
        } finally {
            flock($handle, LOCK_UN);
            fclose($handle);
        }
    }
}
