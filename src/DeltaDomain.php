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
 * Validate physical v2 records before they can supply a base. Neither PHP's associative
 * nor its object view alone can distinguish every invalid representation.
 *
 * @internal
 */
final class DeltaDomain
{
    private const array ENVELOPE = ['stream_id', 'type', 'payload', 'seq', 'recorded_at', 'v', 'codec'];

    /**
     * Require a complete envelope and an exact match with the configured fields.
     *
     * @param array<string, mixed>        $row
     * @param array<string, list<string>> $policy
     *
     * @phpstan-assert array{v: 2, stream_id: string, type: string, seq: int, payload: array<string, mixed>, codec: array<string, mixed>, recorded_at: ?string} $row
     */
    public static function envelope(array $row, string $raw, array $policy): void
    {
        self::keys($row, self::ENVELOPE);
        self::check($row['v'] === 2 && \is_int($row['seq']), 'version or sequence');
        $type = $row['type'];
        self::check(\is_string($row['stream_id']) && \is_string($type), 'identity');
        self::timestamp($row['recorded_at']);
        self::domain($row, $raw);
        $codec = $row['codec'];
        self::check(\is_array($codec) && !array_is_list($codec), 'field map');
        self::check(\is_array($row['payload']) && !array_is_list($row['payload']), 'payload map');
        if (isset($policy[$type])) {
            $declared = array_fill_keys($policy[$type], true);
            self::keys($codec, array_keys(array_intersect_key($row['payload'], $declared)));
        }
    }

    /** Require the exact UTC observation format emitted by Event, preserving historical gaps. */
    private static function timestamp(mixed $value): void
    {
        if ($value === null) {
            return;
        }
        self::check(\is_string($value) && !str_contains($value, "\0"), 'recorded_at');
        $format = 'Y-m-d\TH:i:s.u\Z';
        $date = \DateTimeImmutable::createFromFormat('!' . $format, $value, new \DateTimeZone('UTC'));
        self::check($date !== false && $date->format($format) === $value, 'recorded_at');
    }

    /**
     * Associative decoding alone loses object/list distinctions, duplicate keys and overflowing
     * integers. The object view is temporary and only needed for physical v2 records.
     *
     * @param array<string, mixed> $row
     */
    private static function domain(array $row, string $raw): void
    {
        try {
            $json = json_decode($raw, false, flags: \JSON_BIGINT_AS_STRING | \JSON_THROW_ON_ERROR);
        } catch (\JsonException) {
            throw new CorruptEventException('Invalid object member.');
        }
        self::check(self::members($row, $json) === self::physicalMembers($raw), 'duplicate member');
    }

    /** Count surviving object members and reject values that cannot round-trip as PHP arrays. */
    private static function members(mixed $value, mixed $json): int
    {
        if (!\is_array($value)) {
            self::check(!\is_float($value) || (is_finite($value) && \is_float($json)), 'number');

            return 0;
        }
        self::check(array_is_list($value) === \is_array($json), 'ambiguous object');
        $members = \is_object($json) ? \count($value) : 0;
        $children = (array) $json;
        foreach ($value as $key => $child) {
            $members += self::members($child, $children[$key]);
        }

        return $members;
    }

    /**
     * Count names in already parsed JSON. Removing pairs of backslashes first leaves
     * only genuine escapes before quotes. Consume each entire quoted token once,
     * counting it only when followed by a colon outside the string.
     */
    private static function physicalMembers(string $raw): int
    {
        $tokens = str_replace(['\\\\', '\\"'], '', $raw);
        $count = preg_match_all('~"[^"]*+"(?:\s*+:|(*SKIP)(*F))~', $tokens);

        return $count !== false ? $count : throw new CorruptEventException('Invalid event members.');
    }

    /**
     * Require the exact set of keys, irrespective of their order.
     *
     * @param array<mixed>    $value
     * @param list<array-key> $keys
     */
    public static function keys(array $value, array $keys): void
    {
        self::check(\count($value) === \count($keys) && !array_diff_key($value, array_flip($keys)), 'keys');
    }

    /**
     * Report corruption without echoing a potentially sensitive value.
     *
     * @phpstan-assert true $condition
     */
    public static function check(bool $condition, string $reason): void
    {
        if (!$condition) {
            throw new CorruptEventException('Invalid event ' . $reason . '.');
        }
    }
}
