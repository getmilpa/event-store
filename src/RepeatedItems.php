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
 * A v1 file repeats the first item of growing lists verbatim. Keep at most the
 * two leading items of one record. These are a decode shortcut, never a delta
 * base. A miss always goes through the original full JSON decoder.
 *
 * @internal
 */
final class RepeatedItems
{
    private const MIN_BYTES = 4096;
    private const MAX_BYTES = 524288;
    private const FLAGS = \JSON_UNESCAPED_SLASHES | \JSON_PRESERVE_ZERO_FRACTION;

    /** @var array<string, array{string, string, mixed}> */
    private array $heads = [];

    /**
     * Remember exact tokens from a successfully decoded legacy row only.
     * Bound both the number and size of the retained fragments.
     *
     * @param array<string, mixed> $row
     * @param list<string>         $fields
     */
    public function __construct(array $row, array $fields)
    {
        foreach (\array_slice($fields, 0, 2) as $field) {
            $token = json_encode($row['payload'][$field][0] ?? null, self::FLAGS);
            if ($token !== false && \strlen($token) >= self::MIN_BYTES && \strlen($token) <= self::MAX_BYTES) {
                $key = json_encode($field, self::FLAGS) . ':[';
                $this->heads[$field] = [$key, $key . $token, $row['payload'][$field][0]];
            }
        }
    }

    /**
     * Accept a substitution only at an unambiguous list head. Exact re-encoding
     * of the shortened record rules out duplicate keys, alternative spellings,
     * and a token embedded in quoted data. A versioned row always takes the
     * full domain check on its original bytes.
     *
     * @return array<string, mixed>|null
     */
    public function read(string $raw): ?array
    {
        if ($this->heads === [] || \strlen($raw) < self::MIN_BYTES) {
            return null;
        }
        foreach ($this->heads as [$key, $token]) {
            $offset = strpos($raw, $key);
            if ($offset === false || substr_compare($raw, $token, $offset, \strlen($token)) !== 0
                || strpos($raw, $key, $offset + \strlen($key)) !== false) {
                return null;
            }
            $raw = substr_replace($raw, $key . 'null', $offset, \strlen($token));
        }

        return $this->restore($raw);
    }

    /** @return array<string, mixed>|null */
    private function restore(string $raw): ?array
    {
        $row = json_decode($raw, true);
        if (!\is_array($row['payload'] ?? null) || array_is_list($row['payload'])
            || array_intersect_key($row, ['v' => true, 'codec' => true]) !== []
            || json_encode($row, self::FLAGS) !== rtrim($raw, "\r\n")) {
            return null;
        }
        foreach ($this->heads as $field => [, , $item]) {
            $items = $row['payload'][$field] ?? null;
            if (!\is_array($items) || !array_is_list($items)) {
                return null;
            }
            $row['payload'][$field][0] = $item;
        }

        return $row;
    }
}
