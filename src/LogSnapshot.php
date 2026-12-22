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
     * Release a reader as soon as its upper bound is known. A writer (null path)
     * keeps its exclusive lock from numbering through flush. The opening query
     * cannot inspect bytes beyond the event it returns, so it fingerprints only
     * the consumed prefix. All fingerprinting happens outside the shared lock.
     *
     * @param resource                                  $handle
     * @param array{dev: int, ino: int, size: int}|null $stat
     *
     * @return \Generator<int, string>
     */
    public static function lines($handle, ?string $path, ?array $stat = null, bool $first = false): \Generator
    {
        $stat ??= fstat($handle) ?: throw new \RuntimeException('Unable to measure the event log.');
        if ($path !== null) {
            flock($handle, LOCK_UN) ?: throw new \RuntimeException('Unable to release the event log.');
        }
        $start = ftell($handle);
        $end = $stat['size'];
        $before = $first || $path === null ? null : self::digest($handle, $start, $end);
        $hash = hash_init('xxh128');
        try {
            while (($left = $end - ftell($handle)) > 0) {
                $raw = self::line($handle, $left);
                hash_update($hash, $raw);

                yield $raw;
            }
        } finally {
            // An exception trace can keep a suspended generator alive beyond
            // access(). That read has already failed and its handle is closed.
            if ($path !== null && \is_resource($handle)) {
                self::verify($handle, $path, $stat, $start, $before, hash_final($hash));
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
        if ($line === false) {
            throw new \RuntimeException('Incomplete event log read.');
        }

        return \strlen($line) === $left ? $line : $line . "\n";
    }

    /**
     * Verify the same file and exactly the bytes visited. PHP file timestamps
     * alone cannot distinguish two same-size writes in the same second.
     *
     * @param resource                             $handle
     * @param array{dev: int, ino: int, size: int} $stat
     */
    private static function verify($handle, string $path, array $stat, int $start, ?string $before, string $seen): void
    {
        $through = ftell($handle);
        clearstatcache(true, $path);
        $now = @stat($path);
        if ((fstat($handle)['size'] ?? -1) < $stat['size']
            || ($now['dev'] ?? null) !== $stat['dev'] || $now['ino'] !== $stat['ino']
            || ($through === $stat['size'] && ($before ?? $seen) !== $seen)
            || self::digest($handle, $start, $through) !== $seen) {
            throw new \RuntimeException('Event log changed during replay.');
        }
    }

    /** @param resource $handle */
    private static function digest($handle, int $start, int $end): string
    {
        $hash = hash_init('xxh128');
        if ((ftell($handle) !== $start && fseek($handle, $start) !== 0)
            || hash_update_stream($hash, $handle, $end - $start) !== $end - $start
            || fseek($handle, $start) !== 0) {
            throw new \RuntimeException('Incomplete event log snapshot.');
        }

        return hash_final($hash);
    }
}
