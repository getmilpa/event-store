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

use Milpa\EventStore\Event;
use Milpa\EventStore\EventStoreInterface;
use Milpa\EventStore\FirstEventInterface;
use Milpa\EventStore\SequentialAppendInterface;
use PHPUnit\Framework\TestCase;

/**
 * Behavior every {@see EventStoreInterface} implementation must satisfy, regardless of storage
 * medium. Concrete test cases supply {@see self::createStore()}; implementation-specific behavior
 * (e.g. file durability) lives in the concrete test case, not here.
 */
abstract class EventStoreContractTestCase extends TestCase
{
    abstract protected function createStore(): EventStoreInterface;

    public function testBuiltInStoresAppendOnePastTheGlobalMaximumAndReturnThatFact(): void
    {
        $store = $this->createStore();
        self::assertInstanceOf(SequentialAppendInterface::class, $store);
        self::assertSame(1, $store->appendNext('A', 'start', [])->seq);
        $store->append(new Event('B', 'import', [], 42));
        $store->append(new Event('A', 'later', [], 2));
        $fact = $store->appendNext('A', 'done', ['ticket' => 84]);

        self::assertSame(43, $fact->seq);
        self::assertSame('done', $fact->type);
        self::assertSame('A', $fact->streamId);
        self::assertSame(['ticket' => 84], $fact->payload);
        self::assertNotNull($fact->recordedAt);
        self::assertSame($fact->toArray(), $store->replay('A')[2]->toArray());
        self::assertSame(44, $store->nextSeq());
    }

    public function testExplicitSequencesKeepGlobalMaximumAndStableTiesAcrossNumericStreamNames(): void
    {
        $store = $this->createStore();
        $store->append(new Event('1', 'start', [], 12));
        $store->append(new Event('01', 'another', [], 30));
        $store->append(new Event('1', 'earlier', [], 5));
        $store->append(new Event('1', 'tie', [], 12));

        self::assertSame(31, $store->nextSeq());
        self::assertSame(['1', '01'], $store->streams());
        self::assertSame(['earlier', 'start', 'tie'], array_column($store->replay('1'), 'type'));
        self::assertSame(['earlier', 'start', 'tie'], array_column($store->replayAll()['1'], 'type'));
    }

    public function testPhysicalMarkersInsidePayloadAreOnlyUserData(): void
    {
        $store = $this->createStore();
        $marker = ['mode' => 'delta', 'base_seq' => 1];
        $payload = ['v' => 2, 'items' => [$marker, 'ø/字'], 'codec' => ['items' => $marker], 'last' => null];
        $store->append(new Event('1', 'snapshot', $payload, 7, null));
        $store->append(new Event('1', 'snapshot', $payload, 7, null));

        self::assertSame([$payload, $payload], array_column($store->replay('1'), 'payload'));
        self::assertSame([$payload, $payload], array_column($store->replayAll()['1'], 'payload'));
    }

    public function testFirstAnswersTheFirstEventOfItsTypeInItsStreamAndNothingElse(): void
    {
        $store = $this->createStore();
        self::assertInstanceOf(FirstEventInterface::class, $store);

        $store->append(new Event('B', 'opened', ['by' => 'b'], $store->nextSeq()));
        $store->append(new Event('A', 'noted', ['n' => 0], $store->nextSeq()));
        $store->append(new Event('A', 'opened', ['by' => 'a'], $store->nextSeq()));
        $store->append(new Event('A', 'opened', ['by' => 'later'], $store->nextSeq()));

        $opening = $store->first('A', 'opened');

        self::assertNotNull($opening);
        self::assertSame(['A', 'opened', ['by' => 'a'], 3], [$opening->streamId, $opening->type, $opening->payload, $opening->seq]);
        self::assertEquals($opening, array_values(array_filter($store->replay('A'), static fn (Event $e): bool => $e->type === 'opened'))[0], 'the same event a replay puts first');
        self::assertNull($store->first('A', 'closed'), 'a type the stream never recorded');
        self::assertNull($store->first('C', 'opened'), 'a stream that does not exist');
    }

    public function testReplayReturnsOnlyTheGivenStreamsEventsInSeqOrder(): void
    {
        $store = $this->createStore();

        $store->append(new Event('A', 'StreamStarted', ['post_id' => 1], $store->nextSeq()));
        $store->append(new Event('B', 'StreamStarted', ['post_id' => 2], $store->nextSeq()));
        $store->append(new Event('A', 'submit', [], $store->nextSeq()));
        $store->append(new Event('B', 'submit', [], $store->nextSeq()));
        $store->append(new Event('A', 'grant', [], $store->nextSeq()));

        $eventsA = $store->replay('A');

        $this->assertCount(3, $eventsA);
        $this->assertSame(['StreamStarted', 'submit', 'grant'], array_map(static fn (Event $e): string => $e->type, $eventsA));
        $this->assertSame([1, 3, 5], array_map(static fn (Event $e): int => $e->seq, $eventsA));
        foreach ($eventsA as $event) {
            $this->assertSame('A', $event->streamId);
        }
    }

    public function testTwoStreamsDoNotBleedIntoEachOther(): void
    {
        $store = $this->createStore();

        $store->append(new Event('A', 'StreamStarted', [], $store->nextSeq()));
        $store->append(new Event('B', 'StreamStarted', [], $store->nextSeq()));
        $store->append(new Event('A', 'submit', [], $store->nextSeq()));

        $eventsB = $store->replay('B');

        $this->assertCount(1, $eventsB);
        $this->assertSame('StreamStarted', $eventsB[0]->type);
        $this->assertSame('B', $eventsB[0]->streamId);
    }

    public function testSeqIsMonotonicAcrossTheWholeStoreNotPerStream(): void
    {
        $store = $this->createStore();

        $first = $store->nextSeq();
        $store->append(new Event('A', 'StreamStarted', [], $first));
        $second = $store->nextSeq();
        $store->append(new Event('B', 'StreamStarted', [], $second));
        $third = $store->nextSeq();
        $store->append(new Event('A', 'submit', [], $third));

        $this->assertSame([1, 2, 3], [$first, $second, $third]);
        $this->assertSame(4, $store->nextSeq());
    }

    public function testNextSeqIsOneForAnEmptyStore(): void
    {
        $store = $this->createStore();

        $this->assertSame(1, $store->nextSeq());
    }

    public function testReplayOfAnUnknownStreamIsEmpty(): void
    {
        $store = $this->createStore();
        $store->append(new Event('A', 'StreamStarted', [], $store->nextSeq()));

        $this->assertSame([], $store->replay('does-not-exist'));
    }

    public function testStreamsListsEveryDistinctStreamInFirstAppearanceOrder(): void
    {
        $store = $this->createStore();

        $store->append(new Event('B', 'StreamStarted', [], $store->nextSeq()));
        $store->append(new Event('A', 'StreamStarted', [], $store->nextSeq()));
        $store->append(new Event('B', 'submit', [], $store->nextSeq()));
        $store->append(new Event('B', 'submit', [], $store->nextSeq()));

        $this->assertSame(['B', 'A'], $store->streams());
    }

    public function testStreamNamesUseExactStringsAndTiedSequencesKeepAppendOrder(): void
    {
        $store = $this->createStore();
        $ids = ['01', '1', '1e0', '+1', '1.0', '', '0'];
        foreach ($ids as $id) {
            $store->append(new Event($id, 'first', ['id' => $id], 4));
        }
        $store->append(new Event('1', 'second', [], 2));
        $store->append(new Event('1', 'third', [], 2));
        $store->append(new Event('1', 'last', [], 4));

        self::assertSame($ids, $store->streams());
        $all = $store->replayAll();
        self::assertSame($ids, array_map(static fn (array $events): string => $events[0]->streamId, array_values($all)));
        self::assertSame(['second', 'third', 'first', 'last'], array_column($all['1'], 'type'));
        foreach ($ids as $id) {
            self::assertEquals($store->replay($id), $all[$id]);
        }
    }

    public function testStreamsIsEmptyForAnEmptyStore(): void
    {
        $store = $this->createStore();

        $this->assertSame([], $store->streams());
    }

    public function testReplayAllGroupsEveryStreamInFirstAppearanceOrderEachInSeqOrder(): void
    {
        $store = $this->createStore();

        $store->append(new Event('B', 'StreamStarted', [], $store->nextSeq())); // seq 1
        $store->append(new Event('A', 'StreamStarted', [], $store->nextSeq())); // seq 2
        $store->append(new Event('B', 'submit', [], $store->nextSeq()));         // seq 3
        $store->append(new Event('A', 'grant', [], $store->nextSeq()));          // seq 4

        $all = $store->replayAll();

        // The keys are every stream, in the SAME first-appearance order as streams().
        $this->assertSame(['B', 'A'], array_keys($all));

        // Each stream carries exactly its own events, in seq order — identical to replay(), but the
        // whole store is read in a single pass instead of once per stream.
        foreach (['A', 'B'] as $id) {
            $this->assertEquals($store->replay($id), $all[$id], "replayAll()[$id] must equal replay($id)");
        }
        $this->assertSame([1, 3], array_map(static fn (Event $e): int => $e->seq, $all['B']));
        $this->assertSame([2, 4], array_map(static fn (Event $e): int => $e->seq, $all['A']));
    }

    public function testReplayAllIsEmptyForAnEmptyStore(): void
    {
        $this->assertSame([], $this->createStore()->replayAll());
    }
}
