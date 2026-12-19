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
use Milpa\EventStore\Event;
use Milpa\EventStore\FileEventStore;

final class DeltaWriterTest extends EventStoreContractTestCase
{
    private const POLICY = ['snapshot' => ['items', 'options']];

    private string $path;

    protected function setUp(): void
    {
        $this->path = tempnam(sys_get_temp_dir(), 'delta-write-');
    }

    protected function tearDown(): void
    {
        unlink($this->path);
    }

    protected function createStore(): FileEventStore
    {
        return new FileEventStore($this->path, self::POLICY, self::POLICY, true);
    }

    /** @return list<array<string, mixed>> */
    private function rows(): array
    {
        return array_map(
            static fn (string $raw): array => json_decode($raw, true, flags: JSON_THROW_ON_ERROR),
            file($this->path),
        );
    }

    private static function json(mixed $value): string
    {
        return json_encode($value, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES
            | JSON_UNESCAPED_UNICODE | JSON_PRESERVE_ZERO_FRACTION);
    }

    public function testPhysicalRepresentationAndExactPrefixSuffixPreserveNumericTypes(): void
    {
        $store = $this->createStore();
        $left = ['key' => str_repeat('ø', 900), 'float' => -0.0];
        $right = ['end' => "a/b\u{2028}"];
        $old = [$left, -0.0, 1, ['a' => 1, 'b' => 2], $right];
        $new = [$left, 0.0, 1.0, ['b' => 2, 'a' => 1], $right];
        foreach ([$old, $new] as $i => $items) {
            $store->append(new Event('one', 'snapshot', ['first' => true, 'items' => $items, 'last' => null], $i + 1, null));
        }
        [$first, $second] = $this->rows();
        self::assertSame(2, $first['v']);
        $hash = hash('sha256', self::json($old));
        self::assertSame(['mode' => 'literal', 'sha256' => $hash], $first['codec']['items']);
        self::assertSame(['first' => true, 'items' => null, 'last' => null], $second['payload']);
        self::assertSame([
            'mode' => 'delta', 'base_seq' => 1, 'base_sha256' => $hash,
            'prefix' => 1, 'suffix' => 1, 'middle' => \array_slice($new, 1, 3),
            'result_sha256' => hash('sha256', self::json($new)),
        ], $second['codec']['items']);
        $fresh = (new FileEventStore($this->path))->replay('one');
        self::assertSame(self::json($old), self::json($fresh[0]->payload['items']));
        self::assertSame(self::json($new), self::json($fresh[1]->payload['items']));
    }

    public function testOmittedFieldsAndBareV1RestartTheirOwnChains(): void
    {
        $store = $this->createStore();
        $list = [str_repeat('x', 5000)];
        $both = ['items' => $list, 'options' => $list];
        foreach ([$both, ['items' => $list], $both, [], $both, ['items' => []], ['items' => []]] as $i => $payload) {
            $store->append(new Event('one', 'snapshot', $payload, $i + 1, null));
        }
        $rows = $this->rows();
        self::assertSame('delta', $rows[1]['codec']['items']['mode']);
        self::assertArrayNotHasKey('options', $rows[1]['payload']);
        self::assertArrayNotHasKey('options', $rows[1]['codec']);
        self::assertSame('literal', $rows[2]['codec']['options']['mode']);
        self::assertSame('delta', $rows[2]['codec']['items']['mode']);
        self::assertArrayNotHasKey('v', $rows[3]);
        self::assertArrayNotHasKey('codec', $rows[3]);
        self::assertSame('literal', $rows[4]['codec']['items']['mode']);
        self::assertSame('literal', $rows[6]['codec']['items']['mode']);
        self::assertSame([], $rows[6]['payload']['items']);
    }

    public function testCumulativeBudgetIncludesEverySpecAndMarginAndResetsAtTheNextLiteral(): void
    {
        $store = $this->createStore();
        for ($i = 1; $i <= 65; ++$i) {
            $store->append(new Event('one', 'snapshot', ['items' => [str_repeat('k', 8000), $i]], $i, null));
        }
        $cost = 0;
        $anchors = [];
        foreach ($this->rows() as $row) {
            $seq = $row['seq'];
            $spec = $row['codec']['items'];
            $items = [str_repeat('k', 8000), $seq];
            $previous = [str_repeat('k', 8000), $seq - 1];
            $candidate = [
                'mode' => 'delta', 'base_seq' => $seq - 1, 'base_sha256' => hash('sha256', self::json($previous)),
                'prefix' => 1, 'suffix' => 0, 'middle' => [$seq], 'result_sha256' => hash('sha256', self::json($items)),
            ];
            $cost += \strlen(self::json($candidate)) + 40;
            if ($seq === 1 || $cost >= \strlen(self::json($items))) {
                self::assertSame('literal', $spec['mode']);
                $anchors[] = $seq;
                $cost = 0;
            } else {
                self::assertSame($candidate, $spec);
            }
        }
        self::assertSame([1, 31, 61], $anchors);
    }

    public function testAnEqualPriceStillRequiresALiteral(): void
    {
        $digest = str_repeat('a', 64);
        $price = \strlen(self::json([
            'mode' => 'delta', 'base_seq' => 1, 'base_sha256' => $digest, 'prefix' => 1,
            'suffix' => 0, 'middle' => [], 'result_sha256' => $digest,
        ])) + DeltaCodec::DELTA_MARGIN_BYTES;
        $store = $this->createStore();
        $payload = ['items' => [str_repeat('i', $price - 4)], 'options' => [str_repeat('o', $price - 3)]];
        self::assertSame($price, \strlen(self::json($payload['items'])));
        self::assertSame($price + 1, \strlen(self::json($payload['options'])));
        $store->append(new Event('one', 'snapshot', $payload, 1, null));
        $store->append(new Event('one', 'snapshot', $payload, 2, null));
        $codec = $this->rows()[1]['codec'];
        self::assertSame('literal', $codec['items']['mode']);
        self::assertSame('delta', $codec['options']['mode']);
    }

    public function testDepthCapsEvenCheapDeltasAndReopenRestoresDepth(): void
    {
        $store = $this->createStore();
        for ($i = 1; $i <= 67; ++$i) {
            if ($i === 65) {
                $store = $this->createStore();
                self::assertSame($i, $store->nextSeq());
            }
            $store->append(new Event('one', 'snapshot', ['items' => [str_repeat('x', 24000)]], $i, null));
        }
        $modes = array_map(static fn (array $r): string => $r['codec']['items']['mode'], $this->rows());
        self::assertSame(['literal', ...array_fill(0, 64, 'delta'), 'literal', 'delta'], $modes);
        self::assertCount(67, (new FileEventStore($this->path))->replay('one'));
    }

    public function testTiesAndDisorderFallBackAgainstTheHighestGlobalSequence(): void
    {
        $store = $this->createStore();
        $list = ['items' => [str_repeat('p', 8000)]];
        $store->append(new Event('one', 'snapshot', $list, -1, null));
        $store->append(new Event('two', 'other', [], 20, null));
        foreach ([19, 20, 21, 21, 5, 22] as $seq) {
            $store->append(new Event('one', 'snapshot', $list, $seq, null));
        }
        $modes = array_map(static fn (array $r): string => $r['codec']['items']['mode'] ?? 'v1', $this->rows());
        self::assertSame(['literal', 'v1', 'literal', 'literal', 'delta', 'literal', 'literal', 'delta'], $modes);
        self::assertSame(23, $store->nextSeq());
        self::assertSame([-1, 5, 19, 20, 21, 21, 22], array_column($store->replay('one'), 'seq'));
    }

    public function testInvalidSelectedValuesDoNotWriteEvenAPartialLine(): void
    {
        $store = $this->createStore();
        $store->append(new Event('one', 'snapshot', ['items' => []], 1, null));
        $original = file_get_contents($this->path);
        foreach ([null, 1, false, ['field' => 'x'], [\INF], [\NAN], ["\xff"], [(object) []], array_fill(0, 65_537, null)] as $bad) {
            try {
                $store->append(new Event('one', 'snapshot', ['items' => [], 'options' => $bad], 2, null));
                self::fail('Invalid second field was published.');
            } catch (CorruptEventException $error) {
                self::assertSame($original, file_get_contents($this->path));
            }
        }
    }

    public function testTheFieldLimitCountsCanonicalBytesAndRejectsOneMoreBeforeWriting(): void
    {
        // The format ceiling is independent of the memory needed to hold an extreme row.
        $program = <<<'PHP'
            use Milpa\EventStore\{CorruptEventException, Event, FileEventStore};
            require $argv[1];
            $store = new FileEventStore($argv[2], deltaLists: ['snapshot' => ['items']], writeV2: true);
            $event = static fn (int $n): Event => new Event('one', 'snapshot', ['items' => [str_repeat('x', $n)]], 1, null);
            $store->append($event(33_554_432 - 4));
            $hash = hash_file('sha256', $argv[2]);
            try {
                $store->append($event(33_554_433 - 4));
                exit(2);
            } catch (CorruptEventException) {
                if (hash_file('sha256', $argv[2]) !== $hash) {
                    exit(3);
                }
            }
            $rows = (new FileEventStore($argv[2]))->replay('one');
            if (count($rows) !== 1 || strlen($rows[0]->payload['items'][0]) !== 33_554_432 - 4) {
                exit(4);
            }
            unset($rows);
            $row = $event(33_554_433 - 4)->toArray();
            $digest = hash('sha256', json_encode($row['payload']['items'], JSON_THROW_ON_ERROR));
            $row['codec'] = ['items' => ['mode' => 'literal', 'sha256' => $digest]];
            $row['v'] = 2;
            file_put_contents($argv[2], json_encode($row, JSON_THROW_ON_ERROR) . "\n");
            unset($row);
            try {
                (new FileEventStore($argv[2]))->replayWithoutPayload('snapshot');
                exit(5);
            } catch (CorruptEventException) {
                exit(0);
            }
            PHP;

        $process = proc_open(
            [PHP_BINARY, '-d', 'memory_limit=256M', '-r', $program, __DIR__ . '/../vendor/autoload.php', $this->path],
            [],
            $pipes,
        );
        self::assertIsResource($process);
        self::assertSame(0, proc_close($process));
    }

    public function testASecondWriterCannotAppendADeltaBasedOnAnObsoleteRead(): void
    {
        $store = $this->createStore();
        $items = ['items' => [str_repeat('z', 4096)]];
        $store->append(new Event('one', 'snapshot', $items, 1, null));
        $competing = $this->createStore();
        $number = $competing->nextSeq();
        $store->append(new Event('one', 'snapshot', $items, $store->nextSeq(), null));
        $competing->append(new Event('one', 'snapshot', $items, $number, null));
        $competing->append(new Event('one', 'snapshot', $items, 3, null));
        $competing->append(new Event('one', 'snapshot', $items, $competing->nextSeq(), null));
        $modes = array_map(static fn (array $r): string => $r['codec']['items']['mode'], $this->rows());
        self::assertSame(['literal', 'delta', 'literal', 'literal', 'delta'], $modes);
        self::assertEquals($store->replayAll(), $competing->replayAll());
        self::assertSame([1, 2, 2, 3, 4], array_column($competing->replay('one'), 'seq'));
    }

    public function testTwoProcessesCanReserveTheSameSequenceWithoutSharingAnUnconfirmedBase(): void
    {
        $program = <<<'PHP'
            use Milpa\EventStore\{Event, FileEventStore};
            require $argv[1];
            $store = new FileEventStore($argv[2], deltaLists: ['snapshot' => ['items']], writeV2: true);
            $seq = $store->nextSeq();
            echo $seq, "\n";
            if (fgets(STDIN) !== "go\n") {
                exit(1);
            }
            for ($i = 0; $i < 25; ++$i) {
                $items = [str_repeat('s', 12_000), 'child', $i];
                $store->append(new Event('one', 'snapshot', ['items' => $items], $i === 0 ? $seq : $store->nextSeq(), null));
            }
            PHP;

        $store = $this->createStore();
        $prefix = str_repeat('s', 12_000);
        $store->append(new Event('one', 'snapshot', ['items' => [$prefix]], 1, null));
        $process = proc_open(
            [PHP_BINARY, '-r', $program, __DIR__ . '/../vendor/autoload.php', $this->path],
            [['pipe', 'r'], ['pipe', 'w'], ['pipe', 'w']],
            $pipes,
        );
        self::assertIsResource($process);

        try {
            self::assertSame("2\n", fgets($pipes[1]));
            for ($i = 0; $i < 25; ++$i) {
                $items = [$prefix, 'parent', $i];
                $store->append(new Event('one', 'snapshot', ['items' => $items], $store->nextSeq(), null));
                if ($i === 0) {
                    self::assertSame(3, fwrite($pipes[0], "go\n"));
                }
            }
        } finally {
            foreach ($pipes as $pipe) {
                fclose($pipe);
            }
            $status = proc_close($process);
        }
        self::assertSame(0, $status);
        $events = (new FileEventStore($this->path))->replay('one');
        self::assertCount(51, $events);
        self::assertSame([1, 2, 2], \array_slice(array_column($events, 'seq'), 0, 3));
        foreach (['parent', 'child'] as $source) {
            $items = array_column(array_column($events, 'payload'), 'items');
            $selected = array_filter($items, static fn (array $list): bool => ($list[1] ?? null) === $source);
            self::assertSame(range(0, 24), array_column($selected, 2));
        }
    }

    public function testGrowingPrefixesAndCompactionRemainBoundedAndReplayExactly(): void
    {
        $sizes = [];
        foreach ([1, 2, 4] as $factor) {
            file_put_contents($this->path, '');
            $store = $this->createStore();
            $items = [];
            $expected = [];
            for ($seq = 1; $seq <= 64 * $factor; ++$seq) {
                if ($seq % 50 === 0) {
                    $items = \array_slice($items, -5);
                }
                $items[] = str_repeat((string) $seq, 256);
                $expected[] = self::digestOf($items);
                $store->append(new Event('one', 'snapshot', ['items' => $items], $seq, null));
            }
            $fresh = $this->createStore();
            $actual = array_map(static fn (Event $row): string => self::digestOf($row->payload['items']), $fresh->replay('one'));
            self::assertSame($expected, $actual);
            clearstatcache(true, $this->path);
            $sizes[] = filesize($this->path);
        }
        self::assertLessThan($sizes[0] * 3, $sizes[1]);
        self::assertLessThan($sizes[1] * 3, $sizes[2]);
    }

    /** @param list<string> $items */
    private static function digestOf(array $items): string
    {
        return hash('sha256', self::json($items));
    }
}
