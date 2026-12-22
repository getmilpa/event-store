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
 * A single physical pass over a JSONL log. Keep only the last verified value of each
 * (stream, type, field). A v1 row or an absent field ends that field's chain.
 *
 * @phpstan-type Base array{seq: int, hash: string, items: list<mixed>, depth: int, bytes: int}
 */
final class DeltaCodec
{
    public const int MAX_DELTA_DEPTH = 64;
    public const int MAX_LIST_ITEMS = 65_536;
    public const int MAX_FIELD_BYTES = 33_554_432;
    public const int DELTA_MARGIN_BYTES = 40;

    private const array DELTA = ['mode', 'base_seq', 'base_sha256', 'prefix', 'suffix', 'middle', 'result_sha256'];

    /** @var array<string, array<string, array<string, Base>>> */
    private array $bases = [];

    /** @param array<string, list<string>> $deltaLists optional exact list policy by event type */
    public function __construct(private readonly array $deltaLists = [])
    {
    }

    /**
     * Decode a raw physical line before filtering, sorting, projecting or constructing an event.
     * A caller continuing after an error must first see another self-contained base.
     *
     * @return array<string, mixed>|null the logical record, or null for a blank or non-record line
     *
     * @throws \JsonException        for invalid JSON, as in the original reader
     * @throws CorruptEventException for a malformed envelope or unrecoverable value
     */
    public function decode(string $raw): ?array
    {
        try {
            if (strspn($raw, " \r\n\t") === \strlen($raw)) {
                return null;
            }
            $row = json_decode($raw, true, flags: \JSON_THROW_ON_ERROR);
            if (!\is_array($row)) {
                return null;
            }
            if (!\array_key_exists('v', $row) && !\array_key_exists('codec', $row)) {
                if (\is_string($row['stream_id'] ?? null) && \is_string($row['type'] ?? null)) {
                    unset($this->bases[$row['stream_id']][$row['type']]);
                }

                return $row;
            }

            return $this->expand($row, $raw);
        } catch (\Throwable $error) {
            $this->bases = [];

            throw $error;
        }
    }

    /**
     * Prepare one candidate without advancing a base. The writer validates the actual encoded
     * bytes through decode() and only shares the resulting read after a successful append.
     *
     * @internal
     */
    public function encode(Event $event, bool $confirmed): string
    {
        $row = $event->toArray();
        $codec = [];
        foreach ($this->deltaLists[$event->type] ?? [] as $field) {
            if (!\array_key_exists($field, $event->payload)) {
                continue;
            }
            $codec[$field] = self::specification(
                $event->payload[$field],
                $confirmed ? ($this->bases[$event->streamId][$event->type][$field] ?? null) : null,
            );
            if ($codec[$field]['mode'] === 'delta') {
                $row['payload'][$field] = null;
            }
        }
        return $codec === []
            ? json_encode($row, \JSON_THROW_ON_ERROR | \JSON_UNESCAPED_SLASHES)
            : self::canonical($row + ['v' => 2, 'codec' => $codec]);
    }

    /**
     * Replace placeholders in place. Publish all new bases at once, dropping any absent fields.
     *
     * @param array<string, mixed> $row
     *
     * @return array<string, mixed>
     */
    private function expand(array $row, string $raw): array
    {
        DeltaDomain::envelope($row, $raw, $this->deltaLists);
        $stream = $row['stream_id'];
        $type = $row['type'];
        $next = [];
        foreach ($row['codec'] as $field => $spec) {
            DeltaDomain::check(\array_key_exists($field, $row['payload']), 'missing field');
            $next[$field] = self::restore(
                $spec,
                $row['payload'][$field],
                $row['seq'],
                $this->bases[$stream][$type][$field] ?? null,
            );
            $row['payload'][$field] = $next[$field]['items'];
        }
        $this->bases[$stream][$type] = $next;
        unset($row['v'], $row['codec']);

        return $row;
    }

    /**
     * @param Base|null $base
     *
     * @return Base
     */
    private static function restore(mixed $spec, mixed $value, int $seq, ?array $base): array
    {
        DeltaDomain::check(\is_array($spec), 'specification');
        $depth = 0;
        $bytes = 0;
        if (($spec['mode'] ?? null) === 'literal') {
            DeltaDomain::keys($spec, ['mode', 'sha256']);
            $hash = $spec['sha256'];
        } else {
            DeltaDomain::keys($spec, self::DELTA);
            DeltaDomain::check($spec['mode'] === 'delta' && $value === null, 'placeholder');
            DeltaDomain::check($base !== null && $base['depth'] < self::MAX_DELTA_DEPTH, 'missing or exhausted base');
            DeltaDomain::check($spec['base_seq'] === $base['seq'] && $base['seq'] < $seq, 'base sequence');
            DeltaDomain::check($spec['base_sha256'] === $base['hash'], 'base digest');
            $value = self::splice($base['items'], $spec['prefix'], $spec['suffix'], $spec['middle']);
            $hash = $spec['result_sha256'];
            $depth = $base['depth'] + 1;
            $bytes = self::cost($base, $spec);
        }
        $items = self::items($value);
        DeltaDomain::check($hash === hash('sha256', self::listBytes($items)), 'list digest');

        return ['seq' => $seq, 'hash' => $hash, 'items' => $items, 'depth' => $depth, 'bytes' => $bytes];
    }

    /**
     * Check lengths before allocating the result. Subtract only after bounding the prefix.
     *
     * @param list<mixed> $items
     *
     * @return list<mixed>
     */
    private static function splice(array $items, mixed $prefix, mixed $suffix, mixed $middle): array
    {
        DeltaDomain::check(\is_int($prefix) && $prefix >= 0 && \is_int($suffix) && $suffix >= 0, 'span');
        $size = \count($items);
        DeltaDomain::check($suffix <= $size - $prefix, 'overlap');
        $middle = self::items($middle);
        $length = $prefix + \count($middle) + $suffix;
        DeltaDomain::check($length > 0 && $length <= self::MAX_LIST_ITEMS, 'result length');

        return array_merge(\array_slice($items, 0, $prefix), $middle, \array_slice($items, $size - $suffix));
    }

    /**
     * Include the entire delta specification in the chain budget. A literal resets the budget.
     *
     * @param Base|null $base
     *
     * @return array<string, mixed>
     */
    private static function specification(mixed $value, ?array $base): array
    {
        $items = self::items($value);
        $bytes = self::listBytes($items);
        $literal = ['mode' => 'literal', 'sha256' => hash('sha256', $bytes)];
        if ($items === [] || $base === null || $base['depth'] >= self::MAX_DELTA_DEPTH) {
            return $literal;
        }
        $delta = self::difference($base, $items, $literal['sha256']);

        return self::cost($base, $delta) < \strlen($bytes) ? $delta : $literal;
    }

    /**
     * @param Base                 $base
     * @param array<string, mixed> $spec
     */
    private static function cost(array $base, array $spec): int
    {
        return $base['bytes'] + \strlen(self::canonical($spec)) + self::DELTA_MARGIN_BYTES;
    }

    /**
     * Compare exact values, including key order, integer types and the sign of floating zero.
     *
     * @param Base        $base
     * @param list<mixed> $items
     *
     * @return array<string, mixed>
     */
    private static function difference(array $base, array $items, string $hash): array
    {
        $old = $base['items'];
        $limit = min(\count($old), \count($items));
        $prefix = 0;
        $suffix = 0;
        while ($prefix < $limit && serialize($old[$prefix]) === serialize($items[$prefix])) {
            ++$prefix;
        }
        while ($suffix < $limit - $prefix
            && serialize($old[\count($old) - $suffix - 1]) === serialize($items[\count($items) - $suffix - 1])) {
            ++$suffix;
        }

        return [
            'mode' => 'delta',
            'base_seq' => $base['seq'],
            'base_sha256' => $base['hash'],
            'prefix' => $prefix,
            'suffix' => $suffix,
            'middle' => \array_slice($items, $prefix, \count($items) - $prefix - $suffix),
            'result_sha256' => $hash,
        ];
    }

    /** @return list<mixed> */
    private static function items(mixed $value): array
    {
        DeltaDomain::check(\is_array($value) && array_is_list($value) && \count($value) <= self::MAX_LIST_ITEMS, 'list');

        return $value;
    }

    /** @param list<mixed> $items */
    private static function listBytes(array $items): string
    {
        $bytes = self::canonical($items);
        DeltaDomain::check(\strlen($bytes) <= self::MAX_FIELD_BYTES, 'list bytes');

        return $bytes;
    }

    /** Preserve associative order, Unicode, slashes, floating zero and fractional types. */
    private static function canonical(mixed $value): string
    {
        try {
            return json_encode($value, \JSON_THROW_ON_ERROR | \JSON_UNESCAPED_SLASHES
                | \JSON_UNESCAPED_UNICODE | \JSON_PRESERVE_ZERO_FRACTION);
        } catch (\JsonException) {
            throw new CorruptEventException('Invalid event value.');
        }
    }
}
