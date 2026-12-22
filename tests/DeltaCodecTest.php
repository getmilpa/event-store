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

namespace Milpa\EventStore\Tests;

use Milpa\EventStore\CorruptEventException;
use Milpa\EventStore\DeltaCodec;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class DeltaCodecTest extends TestCase
{
    private const ITEMS = ['α', 'b'];

    private static function digest(mixed $value): string
    {
        return hash('sha256', self::json($value));
    }

    private static function json(mixed $value): string
    {
        return json_encode($value, \JSON_THROW_ON_ERROR | \JSON_UNESCAPED_SLASHES
            | \JSON_UNESCAPED_UNICODE | \JSON_PRESERVE_ZERO_FRACTION);
    }

    /** @return array<string, mixed> */
    private static function literal(mixed $items = self::ITEMS, int $seq = 1): array
    {
        return [
            'stream_id' => 'one', 'type' => 'entry',
            'payload' => ['z' => 'before', 'items' => $items, 'a' => 'after'],
            'seq' => $seq, 'recorded_at' => '2024-02-29T23:59:59.000001Z', 'v' => 2,
            'codec' => ['items' => ['mode' => 'literal', 'sha256' => self::digest($items)]],
        ];
    }

    /** @return array<string, mixed> */
    private static function delta(int $seq = 2): array
    {
        $row = self::literal(null, $seq);
        $row['codec']['items'] = [
            'mode' => 'delta', 'base_seq' => 1, 'base_sha256' => self::digest(self::ITEMS),
            'prefix' => 1, 'suffix' => 1, 'middle' => ['x'], 'result_sha256' => self::digest(['α', 'x', 'b']),
        ];

        return $row;
    }

    /** @return \Generator<string, array{string}> */
    public static function invalidRows(): \Generator
    {
        $literal = self::literal();
        foreach (array_keys($literal) as $key) {
            $case = $literal;
            unset($case[$key]);

            yield 'missing ' . $key => [self::json($case)];
        }
        foreach ([
            'v' => [null, 1, '2', 2.0, true, 3], 'type' => [null, 1], 'seq' => [true, 1.1, '1'],
            'stream_id' => [false, []], 'more' => [1], 'payload' => [null, [], ['z' => 'x']],
            'codec' => [null, [], (object) [], [$literal['codec']['items']], ['items' => 'literal']],
            'recorded_at' => [true, 0, "bad\0date", '2023-02-29T23:59:59.000001Z',
                '2024-01-01T24:00:00.000000Z', '2024-01-01T00:00:00Z', '2024-01-01T01:00:00.000000+01:00'],
        ] as $key => $values) {
            foreach ($values as $i => $value) {
                yield 'bad ' . $key . ' ' . $i => [self::json([$key => $value] + $literal)];
            }
        }
        foreach ([null, 2, 'x', ['a' => 'x'], (object) [], [(object) []], [(object) ['0' => 1]]] as $i => $items) {
            yield 'non-list or ambiguous object ' . $i => [self::json(self::literal($items))];
        }
        $raw = self::json($literal);
        foreach ([
            'duplicate version' => ['"v":2', '"v":false,"\u0076":2'],
            'duplicate codec' => ['"codec":', '"codec":null,"codec":'],
            'duplicate spec' => ['"mode":', '"m\u006fde":false,"mode":'],
            'duplicate payload' => ['"z":', '"z":null,"z":'],
            'missing digest' => ['"sha256":', '"unknown":'],
            'wrong digest' => [self::digest(self::ITEMS), str_repeat('a', 64)],
            'extra spec key' => ['"literal"', '"literal","extra":1'],
            'overflowing integer' => ['"before"', '9223372036854775808'],
            'infinite number' => ['"before"', '1e999'],
            'invalid property' => ['"z":', '"\u0000":'],
        ] as $name => [$old, $new]) {
            yield $name => [str_replace($old, $new, $raw)];
        }
    }

    /** @return \Generator<string, array{string}> */
    public static function invalidDeltas(): \Generator
    {
        $delta = self::delta();
        foreach (array_keys($delta['codec']['items']) as $key) {
            $case = $delta;
            unset($case['codec']['items'][$key]);

            yield 'delta missing ' . $key => [self::json($case)];
        }
        foreach ([
            'base_seq' => [0, true, 1.0, '1'], 'base_sha256' => [str_repeat('b', 64), null],
            'result_sha256' => [str_repeat('a', 64), true], 'extra' => [false], 'mode' => ['other'],
            'prefix' => [true, -1, 1.0, '1', \PHP_INT_MAX], 'suffix' => [null, -1, 2, \PHP_INT_MAX],
            'middle' => [null, 'x', ['k' => 'x'], (object) [], [(object) []]],
        ] as $key => $values) {
            foreach ($values as $i => $value) {
                $case = $delta;
                $case['codec']['items'][$key] = $value;

                yield 'bad delta ' . $key . ' ' . $i => [self::json($case)];
            }
        }

        yield 'sequence tie' => [self::json(self::delta(1))];

        yield 'out of order' => [self::json(self::delta(-1))];

        yield 'different stream' => [self::json(['stream_id' => 'other'] + $delta)];

        yield 'different type' => [self::json(['type' => 'other'] + $delta)];

        $case = $delta;
        $case['payload']['items'] = [];

        yield 'wrong placeholder' => [self::json($case)];

        $case = $delta;
        $case['codec']['items'] = ['prefix' => 0, 'suffix' => 0, 'middle' => [], 'result_sha256' => self::digest([])]
            + $case['codec']['items'];

        yield 'empty delta result' => [self::json($case)];
    }

    #[DataProvider('invalidRows')]
    #[DataProvider('invalidDeltas')]
    public function testEveryRejectedRecordDropsPreviouslyVerifiedBases(string $raw): void
    {
        $codec = new DeltaCodec();
        $codec->decode(self::json(self::literal()));

        try {
            $codec->decode($raw);
            self::fail('Accepted a corrupt record.');
        } catch (CorruptEventException $e) {
            self::assertStringNotContainsString('before', $e->getMessage());
        }
        $this->expectException(CorruptEventException::class);
        $codec->decode(self::json(self::delta()));
    }

    public function testV1SyntaxAndDuplicateSemanticsAreUnchangedButAnErrorDropsTheBase(): void
    {
        $codec = new DeltaCodec();
        self::assertNull($codec->decode(' '));
        self::assertNull($codec->decode('false'));
        self::assertSame(['key' => 2], $codec->decode('{"key":1,"key":2}'));
        $codec->decode(self::json(self::literal()));

        try {
            $codec->decode('{"invalid":');
            self::fail('Expected a syntax error.');
        } catch (\JsonException $e) {
            self::assertSame(\JSON_ERROR_SYNTAX, $e->getCode());
        }
        $this->expectException(CorruptEventException::class);
        $codec->decode(self::json(self::delta()));
    }

    public function testRepeatedLegacyItemsAreEquivalentToDecodingTheUnmodifiedRecord(): void
    {
        $codec = new DeltaCodec(['entry' => ['items', 'other']]);
        $item = ['text' => str_repeat("✓\"\\/", 1200), 'values' => [-0.0, '1', 1, true, null]];
        $row = [
            'stream_id' => 'one', 'type' => 'entry', 'seq' => 1,
            'payload' => ['items' => [$item, 'tail'], 'other' => [$item], 'tag' => 'yes'],
        ];
        $raw = json_encode($row, \JSON_UNESCAPED_SLASHES | \JSON_PRESERVE_ZERO_FRACTION | \JSON_THROW_ON_ERROR);
        $token = json_encode($item, \JSON_UNESCAPED_SLASHES | \JSON_PRESERVE_ZERO_FRACTION | \JSON_THROW_ON_ERROR);
        foreach ([
            $raw . "\r\n",
            str_replace('"tail"', '"changed"', $raw),
            str_replace('"one"', '"two"', $raw),
            str_replace('"tag":"yes"', '"tag":1,"tag":2', $raw),
            str_replace('"items":[', '"items":null,"items":[', $raw),
            str_replace('"items":[', '"extra":{"items":[42]},"items":[', $raw),
            str_replace('"payload":', '"extra":{"items":[' . $token . ']},"payload":', $raw),
            str_replace('"items":[', '"items" : [', $raw),
            str_replace('"items":[', '"\u0069tems":[', $raw),
            str_replace('"items":[' . $token . ',"tail"]', '"items":null', $raw),
            str_replace('"tag":"yes"', '"tag":9223372036854775808', $raw),
            str_replace('true', 'false', $raw),
        ] as $candidate) {
            $codec->decode($raw);
            self::assertSame(serialize(json_decode($candidate, true, flags: \JSON_THROW_ON_ERROR)), serialize($codec->decode($candidate)));
        }
        foreach (['"v":null', '"codec":null', '"v":2', '"v":9'] as $reserved) {
            $codec->decode($raw);
            try {
                $codec->decode('{' . $reserved . ',' . substr($raw, 1));
                self::fail('A reserved envelope bypassed physical validation.');
            } catch (CorruptEventException) {
                self::assertNull((new \ReflectionProperty($codec, 'legacy'))->getValue($codec));
            }
        }
        $codec->decode($raw);
        $this->expectException(\JsonException::class);
        $codec->decode(substr($raw, 0, -1));
    }

    public function testInterleavingAndEscapesDoNotChangeKeysOrAddresses(): void
    {
        $codec = new DeltaCodec();
        $literal = self::literal();
        $literal['payload']['key:"'] = str_repeat("\": \\\"\\\\ / \u{2028}\u{2029}", 2000);
        $copy = $codec->decode(json_encode($literal, \JSON_THROW_ON_ERROR | \JSON_PRETTY_PRINT));
        self::assertSame($literal['payload'], $copy['payload']);
        $copy['payload']['items'] = [];
        $codec->decode(self::json(['type' => 'other'] + $literal));
        $codec->decode('{"stream_id":"other","type":"entry","seq":3,"payload":[]}');
        $row = $codec->decode(self::json(self::delta()));
        self::assertSame(['z' => 'before', 'items' => ['α', 'x', 'b'], 'a' => 'after'], $row['payload']);
        self::assertSame(['stream_id', 'type', 'payload', 'seq', 'recorded_at'], array_keys($row));
    }

    public function testDigestIncludesSignsTypesAndObjectOrderInEverySpan(): void
    {
        $prefix = [-0.0, '1'];
        $suffix = [['b' => 1, 'a' => 0.0]];
        $middle = ['α/雪', 1, 0.0];
        $before = [...$prefix, ...$suffix];
        $after = [...$prefix, ...$middle, ...$suffix];
        $delta = self::delta();
        $delta['codec']['items'] = [
            'base_sha256' => self::digest($before),
            'prefix' => 2,
            'middle' => $middle,
            'result_sha256' => self::digest($after),
        ] + $delta['codec']['items'];

        $codec = new DeltaCodec();
        $codec->decode(self::json(self::literal($before)));
        $restored = $codec->decode(self::json($delta));
        self::assertSame(self::json($after), self::json($restored['payload']['items']));

        foreach ([0 => 0.0, 1 => 1, 3 => '1', 4 => -0.0, 5 => ['a' => 0.0, 'b' => 1]] as $slot => $replacement) {
            $wrong = $after;
            $wrong[$slot] = $replacement;
            $delta['codec']['items']['result_sha256'] = self::digest($wrong);
            $codec->decode(self::json(self::literal($before)));
            try {
                $codec->decode(self::json($delta));
                self::fail('Accepted a different canonical value.');
            } catch (CorruptEventException $error) {
                self::assertSame('Invalid event list digest.', $error->getMessage());
            }
        }
    }

    public function testEscapedQuotesAndColonsCannotMaskDuplicateNamesInsideAList(): void
    {
        $codec = new DeltaCodec();
        foreach (range(0, 12) as $slashes) {
            $value = str_repeat('\\', $slashes) . '":":' . str_repeat('\\', $slashes);
            $literal = self::literal([[$value => $value, 'key' => 1]]);
            $raw = self::json($literal);
            self::assertSame($literal['payload'], $codec->decode($raw)['payload']);
            try {
                $codec->decode(str_replace('"key":1', '"k\u0065y" : 0, "key":1', $raw));
                self::fail('Accepted a duplicate member.');
            } catch (CorruptEventException $error) {
                self::assertSame('Invalid event duplicate member.', $error->getMessage());
            }
        }
    }

    public function testTheOnlyCheckpointBelongsToTheLatestVerifiedBase(): void
    {
        $codec = new DeltaCodec();
        $bases = new \ReflectionProperty($codec, 'bases');
        $active = static fn (): array => $bases->getValue($codec)['one']['entry']['items'];
        $codec->decode(self::json(self::literal()));
        $first = \WeakReference::create($active()['context']);
        $restored = $codec->decode(self::json(self::delta()));
        self::assertNull($first->get());
        self::assertSame(array_map(self::json(...), $restored['payload']['items']), $active()['json']);

        $next = self::delta(3);
        $next['codec']['items'] = [
            'prefix' => 3,
            'base_seq' => 2,
            'base_sha256' => $active()['hash'],
            'suffix' => 0,
            'result_sha256' => self::digest(['α', 'x', 'b', 'x']),
        ] + $next['codec']['items'];
        $copy = clone $codec;
        self::assertSame(['α', 'x', 'b', 'x'], $codec->decode(self::json($next))['payload']['items']);
        self::assertSame(['α', 'x', 'b', 'x'], $copy->decode(self::json($next))['payload']['items']);

        $checkpoint = \WeakReference::create($active()['context']);
        $codec->decode('{"stream_id":"one","type":"entry","payload":{},"seq":4}');
        self::assertNull($checkpoint->get());
        $codec->decode(self::json(self::literal()));
        try {
            $codec->decode(self::json($next));
            self::fail('A stale checkpoint was accepted.');
        } catch (CorruptEventException) {
            self::assertSame([], $bases->getValue($codec));
        }
    }

    public function testOnlyTheLastPhysicalBaseCanBeUsedEvenWhenItsSequenceIsLower(): void
    {
        $codec = new DeltaCodec();
        $codec->decode(self::json(self::literal()));
        $codec->decode(self::json(self::literal(self::ITEMS, -5)));
        $this->expectException(CorruptEventException::class);
        $codec->decode(self::json(self::delta()));
    }

    public function testAbsenceResetsOnlyTheMissingFieldAndTheConfiguredFieldsMustMatch(): void
    {
        $codec = new DeltaCodec(['entry' => ['items', 'options']]);
        $both = self::literal();
        $both['payload']['options'] = self::ITEMS;
        $both['codec']['options'] = $both['codec']['items'];
        $codec->decode(self::json($both));
        $codec->decode(self::json(self::delta()));
        $stale = self::literal([], 3);
        $stale['payload']['options'] = null;
        $stale['codec']['options'] = self::delta()['codec']['items'];

        foreach ([$stale, ['codec' => self::literal()['codec']] + $both] as $row) {
            try {
                $codec->decode(self::json($row));
                self::fail('Missing field or missing base.');
            } catch (CorruptEventException $e) {
                self::assertNotEmpty($e->getMessage());
            }
        }
        self::assertSame($both['payload'], (new DeltaCodec())->decode(self::json($both))['payload']);
        $this->expectException(CorruptEventException::class);
        (new DeltaCodec(['entry' => ['items']]))->decode(self::json($both));
    }

    public function testAValidUneconomicalDeltaIsReadableUpToTheDepthLimit(): void
    {
        $codec = new DeltaCodec();
        $codec->decode(self::json(self::literal()));
        $delta = self::delta();
        $delta['codec']['items']['middle'] = [];
        $delta['codec']['items']['result_sha256'] = self::digest(self::ITEMS);
        for ($i = 1; $i <= 64; ++$i) {
            $delta['seq'] = $i + 1;
            $delta['codec']['items']['base_seq'] = $i;
            self::assertSame(self::ITEMS, $codec->decode(self::json($delta))['payload']['items']);
        }
        $delta['seq'] = 66;
        $delta['codec']['items']['base_seq'] = 65;
        $this->expectException(CorruptEventException::class);
        $codec->decode(self::json($delta));
    }

    public function testListSizeIsCheckedBeforeJoiningIndividuallyValidSpans(): void
    {
        $codec = new DeltaCodec();
        $items = array_fill(0, 65_536, true);
        $codec->decode(self::json(self::literal($items)));
        $row = self::delta();
        $row['codec']['items']['base_sha256'] = self::digest($items);
        $row['codec']['items']['prefix'] = 65_535;
        $row['codec']['items']['result_sha256'] = self::digest([...array_fill(0, 65_535, true), 'x', true]);
        $this->expectException(CorruptEventException::class);
        $codec->decode(self::json($row));
    }
}
