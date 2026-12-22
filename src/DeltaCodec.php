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
 * @phpstan-type Base array{
 *     seq: int, hash: string, items: list<mixed>, depth: int, bytes: int,
 *     json: list<string>, context: \HashContext, prefix: int, suffix: int
 * }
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

    private ?RepeatedItems $legacy = null;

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
            $reused = $this->legacy?->read($raw);
            $row = $reused ?? json_decode($raw, true, flags: \JSON_THROW_ON_ERROR);
            if (!\is_array($row)) {
                return null;
            }
            if (\array_key_exists('v', $row) || \array_key_exists('codec', $row)) {
                $this->legacy = null;

                return $this->expand($row, $raw);
            }

            return $this->unversioned($row, $reused === null && \strlen($raw) <= 2 * 1024 * 1024);
        } catch (\Throwable $error) {
            $this->bases = [];
            $this->legacy = null;

            throw $error;
        }
    }

    /**
     * Even a fast v1 read breaks any versioned chain for this identity.
     *
     * @param array<string, mixed> $row
     *
     * @return array<string, mixed>
     */
    private function unversioned(array $row, bool $remember): array
    {
        if (\is_string($row['stream_id'] ?? null) && \is_string($row['type'] ?? null)) {
            unset($this->bases[$row['stream_id']][$row['type']]);
            // Only shortest round-trippable floating point representations may supply a shortcut.
            if ($remember && isset($this->deltaLists[$row['type']]) && ini_get('serialize_precision') === '-1') {
                $this->legacy = new RepeatedItems($row, $this->deltaLists[$row['type']]);
            }
        }

        return $row;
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
        // Preserve policy order even when the physical payload uses a different key order.
        foreach (array_intersect($this->deltaLists[$event->type] ?? [], array_keys($event->payload)) as $field) {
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
        ['stream_id' => $stream, 'type' => $type] = $row;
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
        if (($spec['mode'] ?? null) === 'literal') {
            DeltaDomain::keys($spec, ['mode', 'sha256']);
            $items = self::items($value);

            return self::verified($seq, $spec['sha256'], $items, array_map(self::canonical(...), $items));
        }
        DeltaDomain::keys($spec, self::DELTA);
        DeltaDomain::check($spec['mode'] === 'delta' && $value === null, 'placeholder');
        DeltaDomain::check($base !== null && $base['depth'] < self::MAX_DELTA_DEPTH, 'missing or exhausted base');
        DeltaDomain::check($spec['base_seq'] === $base['seq'] && $base['seq'] < $seq, 'base sequence');
        DeltaDomain::check($spec['base_sha256'] === $base['hash'], 'base digest');

        return self::splice($base, $spec, $seq);
    }

    /**
     * Check lengths before allocating the result. The value and its canonical
     * representation share the same two slices. Encode only the new middle.
     *
     * @param Base                 $base
     * @param array<string, mixed> $spec
     *
     * @return Base
     */
    private static function splice(array $base, array $spec, int $seq): array
    {
        ['prefix' => $prefix, 'suffix' => $suffix] = $spec;
        DeltaDomain::check(\is_int($prefix) && $prefix >= 0 && \is_int($suffix) && $suffix >= 0, 'span');
        $size = \count($base['items']);
        DeltaDomain::check($suffix <= $size - $prefix, 'overlap');
        $middle = self::items($spec['middle']);
        $length = $prefix + \count($middle) + $suffix;
        DeltaDomain::check($length > 0 && $length <= self::MAX_LIST_ITEMS, 'result length');
        $join = static fn (array $old, array $new): array => array_merge(
            \array_slice($old, 0, $prefix),
            $new,
            \array_slice($old, $size - $suffix),
        );

        return self::verified(
            $seq,
            $spec['result_sha256'],
            $join($base['items'], $middle),
            $join($base['json'], array_map(self::canonical(...), $middle)),
            $prefix,
            $suffix,
            $base['depth'] + 1,
            self::cost($base, $spec),
            $prefix === $size ? $base['context'] : null,
        );
    }

    /**
     * A checkpoint stops just before the closing bracket. Only a complete
     * prefix can extend it. Copy the context before either appending or
     * closing so a rejected digest never advances a published base.
     *
     * @param list<mixed>  $items
     * @param list<string> $json
     *
     * @return Base
     */
    private static function verified(
        int $seq,
        mixed $hash,
        array $items,
        array $json,
        int $prefix = 0,
        int $suffix = 0,
        int $depth = 0,
        int $bytes = 0,
        ?\HashContext $previous = null,
    ): array {
        // Account for both brackets and exactly one comma between adjacent items.
        $length = 1 + max(1, \count($json)) + array_sum(array_map(\strlen(...), $json));
        DeltaDomain::check($length <= self::MAX_FIELD_BYTES, 'list bytes');
        $context = $previous === null ? hash_init('sha256') : hash_copy($previous);
        for ($i = $previous === null ? 0 : $prefix; isset($json[$i]); ++$i) {
            hash_update($context, $i === 0 ? '[' : ',');
            hash_update($context, $json[$i]);
        }
        $closed = hash_copy($context);
        hash_update($closed, $json === [] ? '[]' : ']');
        DeltaDomain::check($hash === hash_final($closed), 'list digest');

        return compact('seq', 'hash', 'items', 'depth', 'bytes', 'json', 'context', 'prefix', 'suffix');
    }

    /**
     * The inherited spans already share their values with the preceding row.
     * Only the inserted span needs admission to the optional read-local pool.
     *
     * @internal
     *
     * @param array<string, mixed>   $row
     * @param list<mixed>            $items
     * @param \Closure(mixed): mixed $intern
     *
     * @return list<mixed>
     */
    public function pool(array $row, string $field, array $items, \Closure $intern): array
    {
        $base = $this->bases[$row['stream_id']][$row['type']][$field] ?? ['prefix' => 0, 'suffix' => 0];
        for ($i = $base['prefix']; $i < \count($items) - $base['suffix']; ++$i) {
            $items[$i] = $intern($items[$i]);
        }

        return $items;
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
        $bytes = self::canonical($items);
        DeltaDomain::check(\strlen($bytes) <= self::MAX_FIELD_BYTES, 'list bytes');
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
        $limit = min(\count($base['items']), \count($items));
        $prefix = self::shared($base['items'], $items, $limit);
        $suffix = self::shared(array_reverse($base['items']), array_reverse($items), $limit - $prefix);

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

    /**
     * @param list<mixed> $old
     * @param list<mixed> $items
     */
    private static function shared(array $old, array $items, int $limit): int
    {
        $i = 0;
        while ($i < $limit && serialize($old[$i]) === serialize($items[$i])) {
            ++$i;
        }

        return $i;
    }

    /** @return list<mixed> */
    private static function items(mixed $value): array
    {
        DeltaDomain::check(\is_array($value) && array_is_list($value) && \count($value) <= self::MAX_LIST_ITEMS, 'list');

        return $value;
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
