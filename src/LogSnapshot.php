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
 * A frozen range of an append-only file. The caller owns the handle and has already
 * waited for the previous writer. Growth belongs to the next reader. A shortened,
 * replaced or overwritten range must never become a completed read.
 *
 * @internal
 */
final class LogSnapshot
{
    /**
     * Capture the upper bound from the locked descriptor, never from a path lookup.
     *
     * @param resource $handle
     *
     * @return array{dev: int, ino: int, size: int}
     */
    public static function measure($handle): array
    {
        return fstat($handle) ?: throw new \RuntimeException('Unable to measure the event log.');
    }

    /**
     * Release a reader as soon as its upper bound is known. A writer (null path)
     * keeps its exclusive lock from numbering through flush. The opening query
     * cannot inspect bytes beyond the event it returns, so it fingerprints only
     * the consumed prefix. All fingerprinting happens outside the shared lock.
     *
     * @param resource                                  $handle
     * @param array{dev: int, ino: int, size: int}|null $stat
     * @param array{int, string|null}|null              $anchor
     *
     * @return \Generator<int, string>
     */
    public static function lines($handle, ?string $path, ?array $stat = null, bool $first = false, ?array $anchor = null): \Generator
    {
        $stat ??= self::measure($handle);
        if ($path !== null) {
            flock($handle, LOCK_UN) ?: throw new \RuntimeException('Unable to release the event log.');
        }
        $start = ftell($handle);
        // A cold pass needs its own initial fingerprint. A resumed pass already
        // has a verified anchor. Re-read that line and the tail together at close.
        $before = $first || $path === null || $anchor !== null
            ? null
            : self::digest($handle, $start, $stat['size'], rewind: true);
        $hash = hash_init('xxh128');
        try {
            while (($left = $stat['size'] - ftell($handle)) > 0) {
                $raw = self::line($handle, $left);
                hash_update($hash, $raw);

                yield $raw;
            }
        } finally {
            // An exception trace can keep a suspended generator alive beyond
            // access(). That read has already failed and its handle is closed.
            if ($path !== null && \is_resource($handle)) {
                self::verify($handle, $path, $stat, $start, $before, hash_final($hash), $anchor);
            }
        }
    }

    /**
     * stream_get_line grows with the record, not the remaining file size. It
     * consumes and strips a delimiter only when the delimiter is inside the range.
     *
     * @param resource     $handle
     * @param positive-int $left
     */
    private static function line($handle, int $left): string
    {
        $line = stream_get_line($handle, $left, "\n");

        return match (true) {
            $line === false => throw new \RuntimeException('Incomplete event log read.'),
            \strlen($line) === $left => $line,
            default => $line . "\n",
        };
    }

    /**
     * The path must still designate the same file. Growth is harmless.
     *
     * @param resource                             $handle
     * @param array{dev: int, ino: int, size: int} $stat
     */
    private static function sameFile($handle, string $path, array $stat): bool
    {
        clearstatcache(true, $path);
        $now = @stat($path);

        return (fstat($handle)['size'] ?? -1) >= $stat['size']
            && ($now['dev'] ?? null) === $stat['dev'] && $now['ino'] === $stat['ino'];
    }

    /**
     * Recheck every byte visited, including a cursor's admission line. Two
     * same-size writes in the same second can share both PHP timestamps.
     * The last two checks read adjacent ranges without seeking between them.
     *
     * @param resource                             $handle
     * @param array{dev: int, ino: int, size: int} $stat
     * @param array{int, string|null}|null         $anchor
     */
    private static function verify($handle, string $path, array $stat, int $start, ?string $before, string $seen, ?array $anchor): void
    {
        $through = ftell($handle);
        if (!self::sameFile($handle, $path, $stat)
            || ($through === $stat['size'] && ($before ?? $seen) !== $seen)
            || ($anchor !== null && self::digest($handle, $anchor[0], $start) !== $anchor[1])
            || self::digest($handle, $start, $through) !== $seen) {
            throw new \RuntimeException('Event log changed during replay.');
        }
    }

    /** @param resource $handle */
    private static function digest($handle, int $start, int $end, bool $rewind = false): string
    {
        $hash = hash_init('xxh128');
        if ((ftell($handle) !== $start && fseek($handle, $start) !== 0)
            || hash_update_stream($hash, $handle, $end - $start) !== $end - $start
            || ($rewind && fseek($handle, $start) !== 0)) {
            throw new \RuntimeException('Incomplete event log snapshot.');
        }

        return hash_final($hash);
    }
}
