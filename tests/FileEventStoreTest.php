<?php

/**
 * This file is part of the Milpa framework.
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
use Milpa\EventStore\Event;
use Milpa\EventStore\EventStoreInterface;
use Milpa\EventStore\FileEventStore;
use Milpa\EventStore\ReadPayloads;

final class FileEventStoreTest extends EventStoreContractTestCase
{
    private string $path;

    protected function setUp(): void
    {
        $this->path = sys_get_temp_dir() . '/event-store-' . uniqid('', true) . '.jsonl';
    }

    protected function tearDown(): void
    {
        @unlink($this->path);
    }

    protected function createStore(): EventStoreInterface
    {
        return new FileEventStore($this->path);
    }

    public function testDefaultWriterRetainsTheV1WireFormatWithEitherListPolicy(): void
    {
        $event = new Event('one', 'snapshot', ['items' => ["é/\u{2028}", 1.0, -0.0, false]], 2, null);
        $policy = ['snapshot' => ['items']];
        $plain = json_encode($event->toArray(), JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES) . "\n";
        (new FileEventStore($this->path))->append($event);
        (new FileEventStore($this->path, $policy))->append($event);
        (new FileEventStore($this->path, $policy, $policy))->append($event);
        (new FileEventStore($this->path, writeV2: true))->append($event);
        self::assertSame(str_repeat($plain, 4), file_get_contents($this->path));
    }

    public function testEveryReaderChecksCorruptV2EvenOnUnrelatedStreamsAndOmittedBodies(): void
    {
        $store = new FileEventStore($this->path, deltaLists: ['snapshot' => ['items']], writeV2: true);
        $first = new Event('A', 'opening', ['ok' => true], 1, null);
        $store->append($first);
        $store->append(new Event('B', 'snapshot', ['items' => ['private']], 2, null));
        $valid = file_get_contents($this->path);
        file_put_contents($this->path, str_replace('private', 'changed', $valid));
        self::assertEquals($first, $store->first('A', 'opening'));

        foreach ([
            $store->streams(...), $store->nextSeq(...), $store->replayAll(...),
            fn () => $store->first('B', 'snapshot'), fn () => $store->replay('A'),
            fn () => $store->replayWithoutPayload('snapshot'),
            fn () => $store->replayWithoutPayload('snapshot', 'B'),
            fn () => (new FileEventStore($this->path))->replay('A'),
        ] as $read) {
            try {
                $read();
                self::fail('A corrupt body must fail before filtering or projection.');
            } catch (CorruptEventException $e) {
                self::assertStringNotContainsString('changed', $e->getMessage());
            }
        }
        file_put_contents($this->path, $valid);
        self::assertSame(3, $store->nextSeq());
        self::assertSame(['items' => ['private']], $store->first('B', 'snapshot')?->payload);
    }

    public function testInterleavedV1AndV2KeepLogicalOrderAndResetOnlyTheirOwnTuple(): void
    {
        $plain = new FileEventStore($this->path);
        $dual = new FileEventStore($this->path, deltaLists: ['snapshot' => ['items', 'extra']], writeV2: true);
        $items = [str_repeat('x', 8000), ['mode' => 'delta', 'base_seq' => 1]];
        $full = ['z' => false, 'items' => $items, 'a' => 'last', 'extra' => []];
        $time = new \DateTimeImmutable('2024-03-01T00:59:59.000005+01:00');
        $events = [];
        foreach (['A', 'B', 'A', 'A', 'B', 'A', 'A'] as $index => $stream) {
            $event = new Event($stream, 'snapshot', $full, $index + 1, $time);
            $events[$stream][] = $event->toArray();
            if ($index === 3) {
                $plain->append($event);
                self::assertSame(5, $dual->nextSeq());
            } else {
                $dual->append($event);
            }
        }

        $modes = array_map(static fn (string $line): string => json_decode($line, true)['codec']['items']['mode'] ?? 'v1', file($this->path));
        self::assertSame(['literal', 'literal', 'delta', 'v1', 'delta', 'literal', 'delta'], $modes);
        foreach ([$plain, $dual, new FileEventStore($this->path)] as $reader) {
            self::assertSame(['A', 'B'], $reader->streams());
            self::assertSame(8, $reader->nextSeq());
            self::assertSame($events['A'][0], $reader->first('A', 'snapshot')?->toArray());
            foreach ($reader->replayAll() as $id => $rows) {
                self::assertSame($events[$id], array_map(static fn (Event $e): array => $e->toArray(), $rows));
                self::assertEquals($rows, $reader->replay($id));
            }
        }
    }

    public function testTheLogFileHasOneLinePerAppendedEvent(): void
    {
        $store = new FileEventStore($this->path);

        $store->append(new Event('A', 'StreamStarted', ['post_id' => 1], $store->nextSeq()));
        $store->append(new Event('B', 'StreamStarted', ['post_id' => 2], $store->nextSeq()));
        $store->append(new Event('A', 'submit', [], $store->nextSeq()));
        $store->append(new Event('B', 'submit', [], $store->nextSeq()));
        $store->append(new Event('A', 'grant', [], $store->nextSeq()));

        $lines = array_filter(explode("\n", (string) file_get_contents($this->path)), static fn (string $l): bool => trim($l) !== '');

        $this->assertCount(5, $lines);
    }

    public function testAnAppendedLineCarriesTheRecordedWallClock(): void
    {
        $store = new FileEventStore($this->path);
        $recordedAt = new \DateTimeImmutable('2026-08-17T20:00:00.123456-06:00');

        $store->append(new Event('A', 'StreamStarted', [], $store->nextSeq(), $recordedAt));

        $line = json_decode((string) file_get_contents($this->path), true, flags: JSON_THROW_ON_ERROR);

        $this->assertSame('2026-08-18T02:00:00.123456Z', $line['recorded_at'] ?? null);
    }

    public function testALegacyLineReplaysWithAnUnknownWallClock(): void
    {
        file_put_contents($this->path, json_encode([
            'stream_id' => 'A',
            'type' => 'StreamStarted',
            'payload' => [],
            'seq' => 1,
        ], JSON_THROW_ON_ERROR) . "\n");

        $event = (new FileEventStore($this->path))->replay('A')[0];

        $this->assertNull($event->recordedAt);
    }

    public function testAFreshFileEventStoreOverTheSameFileReplaysIdentically(): void
    {
        $store = new FileEventStore($this->path);
        $store->append(new Event('A', 'StreamStarted', ['post_id' => 1], $store->nextSeq()));
        $store->append(new Event('A', 'submit', [], $store->nextSeq()));

        $original = $store->replay('A');

        $fresh = new FileEventStore($this->path);
        $replayed = $fresh->replay('A');

        $this->assertEquals($original, $replayed);
        $this->assertSame(3, $fresh->nextSeq(), 'nextSeq must continue from the persisted log, not reset');
    }

    /**
     * Numbering the next event and replaying one stream read the log a line at a time (greenhouse evidence/1042):
     * a long agent session died at PHP's 128 MB on an append, because every append decoded the whole ledger —
     * every stream — to find the highest `seq`.
     */
    public function testNextSeqAndReplayDoNotHoldTheWholeLogInMemory(): void
    {
        $rows = '';
        for ($i = 1; $i <= 2000; ++$i) {
            $rows .= json_encode(['stream_id' => 'other', 'type' => 'noise', 'payload' => ['result' => str_repeat('r', 4000)], 'seq' => $i]) . "\n";
        }
        $rows .= json_encode(['stream_id' => 'mine', 'type' => 'kept', 'payload' => [], 'seq' => 2001]) . "\n";
        file_put_contents($this->path, $rows);
        $store = new FileEventStore($this->path);

        $base = memory_get_usage();
        memory_reset_peak_usage();
        $next = $store->nextSeq();
        $mine = $store->replay('mine');
        $peak = memory_get_peak_usage() - $base;

        $this->assertSame(2002, $next);
        $this->assertSame(['kept'], array_map(static fn (Event $e): string => $e->type, $mine));
        $this->assertLessThan(1024 * 1024, $peak, sprintf('this 8 MB log read whole cost ~10 MB (measured on 0.3.0); a line at a time it cost %.1f MB', $peak / 1048576));
    }

    public function testOnlyTheRequestedPayloadIsOmittedAndOnlyInTheProjection(): void
    {
        $store = new FileEventStore($this->path);
        self::assertSame([], $store->replayWithoutPayload('snapshot'));
        self::assertSame([], $store->replayWithoutPayload('snapshot', 'A'));
        $clock = new \DateTimeImmutable('2026-08-17T20:00:00.123456-06:00');
        $store->append(new Event('A', 'snapshot', ['items' => ['earliest']], 9, $clock));
        $store->append(new Event('B', 'snapshot', ['items' => ['other']], 1, null));
        $store->append(new Event('A', 'state', ['status' => true], 3, null));
        $store->append(new Event('A', 'snapshot', ['items' => ['latest']], 9, null));
        $original = file_get_contents($this->path);
        $projected = $store->replayWithoutPayload('snapshot', 'A');
        $all = $store->replayWithoutPayload('snapshot');
        self::assertSame(['A', 'B'], array_keys($all));
        self::assertEquals(['A' => $all['A']], $projected);
        self::assertSame([3, 9, 9], array_column($all['A'], 'seq'));
        self::assertSame(['state', 'snapshot', 'snapshot'], array_column($all['A'], 'type'));
        self::assertSame([['status' => true], [], []], array_column($all['A'], 'payload'));
        self::assertSame([], $all['B'][0]->payload);
        self::assertEquals($clock, $all['A'][1]->recordedAt);
        self::assertNull($all['A'][2]->recordedAt);
        self::assertSame(['earliest'], $store->first('A', 'snapshot')?->payload['items']);
        self::assertSame(['latest'], $store->replay('A')[2]->payload['items']);
        self::assertSame(['other'], $store->replayAll()['B'][0]->payload['items']);
        self::assertSame($original, file_get_contents($this->path));
    }

    public function testEnumerationAndProjectionStillValidateTheOriginalRow(): void
    {
        $store = new FileEventStore($this->path);
        file_put_contents($this->path, '{"stream_id":"a","type":"snapshot","payload":false,"seq":1}' . "\n");

        foreach ([$store->streams(...), $store->replayAll(...), fn () => $store->replayWithoutPayload('snapshot')] as $read) {
            try {
                $read();
                self::fail('a malformed payload must not become a valid event');
            } catch (\TypeError $error) {
                self::assertStringContainsString('payload', $error->getMessage());
            }
        }
    }

    public function testProjectionAllowsAMissingLegacyObservationAndRejectsANonString(): void
    {
        $store = new FileEventStore($this->path);
        file_put_contents($this->path, '{"stream_id":"a","type":"snapshot","payload":[],"seq":1}' . "\n");
        self::assertNull($store->replayWithoutPayload('snapshot', 'a')['a'][0]->recordedAt);

        file_put_contents($this->path, '{"stream_id":"a","type":"snapshot","payload":[],"seq":2,"recorded_at":0}' . "\n", \FILE_APPEND);
        $this->expectException(\TypeError::class);
        $store->replayWithoutPayload('snapshot', 'a');
    }

    public function testListInterningAndProjectionKeepRepeatedValuesWithinTheReadBudget(): void
    {
        $writer = new FileEventStore($this->path);
        $payload = ['items' => [['value' => str_repeat('a', 8000)]], 'unselected' => [false, 0, '0']];
        for ($i = 0; $i < 1000; ++$i) {
            $writer->append(new Event('A', 'snapshot', $payload, $i + 1, null));
        }
        $reader = new FileEventStore($this->path, ['snapshot' => ['items']]);
        $before = memory_get_usage();
        memory_reset_peak_usage();
        self::assertSame(['A'], $reader->streams());
        $unrelated = new FileEventStore($this->path, ['other' => ['items']]);
        $light = $unrelated->replayWithoutPayload('snapshot', 'A');
        $full = $reader->replayAll();
        $peak = memory_get_peak_usage() - $before;

        self::assertCount(1000, $light['A']);
        self::assertSame([], $light['A'][999]->payload);
        self::assertSame($payload, $full['A'][999]->payload);
        self::assertLessThan(4 * 1024 * 1024, $peak, 'one repeated 8 KB value, even with two live reads');
    }

    public function testOnlySelectedListItemsArePooledWithinTheSameStreamAndField(): void
    {
        $pool = new ReadPayloads(['snapshot' => ['items', 'options']]);
        $items = [['id' => 1], ['id' => '1'], ['id' => true], null, 0, 'text', ['id' => 1]];
        $payload = ['items' => $items, 'options' => $items, 'other' => $items];
        foreach (['1', '01'] as $id) {
            $row = (new Event($id, 'snapshot', $payload, 1))->toArray();
            self::assertSame($payload, $pool->decode($row, null)->payload);
            self::assertSame($payload, $pool->decode($row, null)->payload);
        }
        $map = ['x' => ['id' => 'map']];
        $unselected = ['items' => $map, 'options' => 'not a list'];
        self::assertSame($unselected, $pool->decode((new Event('1', 'snapshot', $unselected, 2))->toArray(), null)->payload);
        $index = (new \ReflectionProperty($pool, 'items'))->getValue($pool);
        self::assertCount(2, $index);
        foreach ($index as $fields) {
            self::assertSame(['items', 'options'], array_keys($fields));
            self::assertCount(4, $fields['items']);
            self::assertSame($fields['items'], $fields['options']);
        }
    }

    public function testCollisionsAndAdmissionLimitsCannotSubstituteValues(): void
    {
        $pool = new ReadPayloads(['snapshot' => ['items']]);
        $row = (new Event('A', 'snapshot', ['items' => [['id' => 1]]], 1))->toArray();
        $pool->decode($row, null);
        $index = new \ReflectionProperty($pool, 'items');
        $saved = $index->getValue($pool);
        $digest = array_key_first($saved['A']['items']);
        // Deliberately seed a collision whose PHP loose comparison would return true.
        $saved['A']['items'][$digest] = ['id' => true];
        $index->setValue($pool, $saved);
        self::assertSame($row['payload'], $pool->decode($row, null)->payload);

        foreach (['bytes', 'entries'] as $budget) {
            $limited = new ReadPayloads(['snapshot' => ['items']]);
            (new \ReflectionProperty($limited, $budget))->setValue($limited, \PHP_INT_MAX - 1);
            self::assertSame($row['payload'], $limited->decode($row, null)->payload);
            self::assertSame([], $index->getValue($limited));
        }
    }

    public function testNextSeqIsOneForAMissingLogFile(): void
    {
        $store = new FileEventStore($this->path);

        $this->assertFalse(is_file($this->path));
        $this->assertSame(1, $store->nextSeq());
    }

    public function testAppendCreatesTheParentDirectoryWhenMissing(): void
    {
        $nestedPath = sys_get_temp_dir() . '/event-store-nested-' . uniqid('', true) . '/events.jsonl';
        $store = new FileEventStore($nestedPath);

        $store->append(new Event('A', 'StreamStarted', [], $store->nextSeq()));

        $this->assertFileExists($nestedPath);
        $this->assertCount(1, $store->replay('A'));

        @unlink($nestedPath);
        @rmdir(\dirname($nestedPath));
    }
}
