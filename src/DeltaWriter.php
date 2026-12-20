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
 * Append under the file store's exclusive lock. Only the exact end of a completed read
 * can authorize a delta. Never scan a growing file just to recover a missing base.
 *
 * @internal
 */
final readonly class DeltaWriter
{
    /** @param array<string, list<string>> $deltaLists */
    public function __construct(private array $deltaLists, private bool $writeV2)
    {
    }

    /**
     * The caller has detached its read. Only return it after the entire append is visible.
     * Historical writes keep their original wire options and lazy cache extension.
     *
     * @param resource $handle a locked a+ handle
     */
    public function append($handle, Event $event, ?StreamRead $read): ?StreamRead
    {
        $stat = fstat($handle);
        if ($stat === false) {
            throw new \RuntimeException('Unable to measure the event log.');
        }
        if (!$this->writeV2) {
            $line = json_encode($event->toArray(), \JSON_THROW_ON_ERROR | \JSON_UNESCAPED_SLASHES);
            // Only appendNext supplies the uncached read of a valid final row without a newline.
            $separator = $read?->complete() === false ? "\n" : '';
            self::write($handle, $stat['size'], $separator . $line . "\n");

            return $read?->complete() ? $read : null;
        }

        if ($stat['size'] === 0) {
            $read = new StreamRead($stat, null, new ReadPayloads([], $this->deltaLists), null);
        } elseif (!$read?->atEnd($handle, $stat)) {
            $read = null;
        }
        $codec = $read?->payloads->codec ?? new DeltaCodec($this->deltaLists);
        $raw = $codec->encode($event, $read !== null && $event->seq > $read->maxSeq()) . "\n";
        $row = $codec->decode($raw);
        if ($row === null) {
            throw new CorruptEventException('Unable to recover the encoded event.');
        }

        $separator = $read === null && !self::terminated($handle) ? "\n" : '';
        self::write($handle, $stat['size'], $separator . $raw);
        $read?->advance($raw);
        $read?->accept($row);

        return $read;
    }

    /**
     * Never truncate a partial line or join a new object to it.
     *
     * @param resource $handle
     */
    private static function terminated($handle): bool
    {
        if (fseek($handle, -1, \SEEK_END) !== 0 || \strlen($tail = (string) fread($handle, 1)) !== 1) {
            throw new \RuntimeException('Unable to inspect the event log tail.');
        }

        return $tail === "\n";
    }

    /**
     * Complete short writes. A zero write, failed flush or wrong final size invalidates the read.
     *
     * @param resource $handle
     */
    private static function write($handle, int $size, string $bytes): void
    {
        $length = \strlen($bytes);
        $offset = 0;
        while ($offset < $length) {
            $written = fwrite($handle, $offset === 0 ? $bytes : substr($bytes, $offset));
            if ($written === false || $written === 0) {
                throw new \RuntimeException('Incomplete event log write.');
            }
            $offset += $written;
        }
        if (!fflush($handle) || (fstat($handle)['size'] ?? null) !== $size + $length) {
            throw new \RuntimeException('Unconfirmed event log write.');
        }
    }
}
