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
use Milpa\EventStore\FileEventStore;
use PHPUnit\Framework\TestCase;

/**
 * One read of the log, shared: an instance remembers where its last read ended and the last stream it
 * replayed, and asks the file only for what was appended since (greenhouse evidence/1045). An agent leg
 * read its own 21 MB session 28 times in one step and held four decoded copies at once.
 *
 * Every test here compares against what a FRESH instance reads from the same file — the only truth the
 * log has — and counts the bytes each call reads through {@see CountingFile}, so «not read again» is a
 * number, not an inference.
 */
final class FileEventStoreSharedReadTest extends TestCase
{
    private string $file;

    private string $path;

    protected function setUp(): void
    {
        CountingFile::register();
        $this->file = sys_get_temp_dir() . '/event-store-shared-' . uniqid('', true) . '.jsonl';
        $this->path = CountingFile::SCHEME . '://' . $this->file;
    }

    protected function tearDown(): void
    {
        @unlink($this->file);
    }

    public function testAnUnconfirmedWriterOnlyReadsTheTailAndStaysLiteralUntilACompleteRead(): void
    {
        $this->seed(['old' => 3000]);
        $store = $this->writer();
        $items = ['items' => [str_repeat('v', 4000)]];
        CountingFile::$read = 0;
        $store->append(new Event('A', 'snapshot', $items, 3001, null));
        $store->append(new Event('A', 'snapshot', $items, 3002, null));
        self::assertLessThan(100, CountingFile::$read);
        self::assertSame('literal', $this->lastMode());
        self::assertSame(3003, $store->nextSeq());
        CountingFile::$read = 0;
        $store->append(new Event('A', 'snapshot', $items, 3003, null));
        self::assertLessThan(5000, CountingFile::$read);
        self::assertSame('delta', $this->lastMode());

        $other = new FileEventStore($this->file);
        $other->append(new Event('B', 'other', [], 3004, null));
        CountingFile::$read = 0;
        $store->append(new Event('A', 'snapshot', $items, 3005, null));
        $store->append(new Event('A', 'snapshot', $items, 3006, null));
        self::assertLessThan(100, CountingFile::$read);
        self::assertSame('literal', $this->lastMode());
        self::assertCount(5, $store->replay('A'));
        $store->append(new Event('A', 'snapshot', $items, 3007, null));
        self::assertSame('delta', $this->lastMode());
    }

    public function testAColdProjectionKeepsOnlyTheProjectionAndItsLatestBase(): void
    {
        $writer = $this->writer();
        for ($i = 1; $i <= 20; ++$i) {
            $writer->append(new Event('A', 'snapshot', ['items' => [str_repeat('k', 8000), $i]], $i, null));
        }
        $reader = $this->writer();
        $projected = $reader->replayWithoutPayload('snapshot', 'A')['A'];
        self::assertSame(array_fill(0, 20, []), array_column($projected, 'payload'));
        $reader->append(new Event('A', 'snapshot', ['items' => [str_repeat('k', 8000), 21]], 21, null));
        self::assertSame('delta', $this->lastMode());
        CountingFile::$read = 0;
        $complete = $reader->replay('A');
        self::assertGreaterThan(8000, CountingFile::$read);
        self::assertSame(21, $complete[20]->payload['items'][1]);
        CountingFile::$read = 0;
        self::assertSame([], $reader->replayWithoutPayload('snapshot', 'A')['A'][20]->payload);
        self::assertSame($complete[0], $reader->replay('A')[0]);
        self::assertLessThan(2000, CountingFile::$read);
    }

    public function testSameSizeReplacementTruncationAndChangedLastLineDisallowDeltas(): void
    {
        $writer = $this->writer();
        $event = static fn (int $i): Event => new Event('one', 'snapshot', ['items' => [str_repeat('v', 4096)]], $i, null);
        $writer->append($event(1));
        $original = file_get_contents($this->file);
        file_put_contents($this->file . '.new', $original);
        rename($this->file . '.new', $this->file);
        $writer->append($event(2));
        self::assertSame('literal', $this->lastMode());
        self::assertSame(3, $writer->nextSeq());
        $writer->append($event(3));
        self::assertSame('delta', $this->lastMode());

        file_put_contents($this->file, $original);
        $writer->append($event(4));
        self::assertSame('literal', $this->lastMode());
        self::assertSame(5, $writer->nextSeq());
        file_put_contents($this->file, str_replace('"seq":4', '"seq":2', file_get_contents($this->file)));
        $writer->append($event(5));
        self::assertSame('literal', $this->lastMode());
        self::assertSame([1, 2, 5], array_column($writer->replay('one'), 'seq'));
    }

    public function testIncompleteTailIsSeparatedWithoutTruncatingOrRepairingIt(): void
    {
        $store = $this->writer();
        $event = static fn (int $i): Event => new Event('one', 'snapshot', ['items' => [str_repeat('a', 3000)]], $i, null);
        $store->append($event(1));
        $first = rtrim(file_get_contents($this->file));
        file_put_contents($this->file, $first);
        $store->append($event(2));
        self::assertSame('literal', $this->lastMode());
        self::assertStringStartsWith($first . "\n", file_get_contents($this->file));
        self::assertCount(2, $store->replay('one'));

        file_put_contents($this->file, '{"cut":', FILE_APPEND);
        $partial = file_get_contents($this->file);
        $store->append($event(3));
        self::assertStringStartsWith($partial . "\n", file_get_contents($this->file));
        self::assertSame('literal', $this->lastMode());
        $this->expectException(\JsonException::class);
        $store->replayAll();
    }

    public function testNumberingAndWritingBothExcludeASecondReader(): void
    {
        $this->seed(['one' => 2]);
        $other = fopen($this->file, 'r');
        $steps = [];
        CountingFile::$onRead = static function () use ($other, &$steps): void {
            self::assertFalse(flock($other, LOCK_SH | LOCK_NB));
            $steps[] = 'scan';
        };
        CountingFile::$onWrite = static function ($handle, string $bytes) use ($other, &$steps): int {
            self::assertFalse(flock($other, LOCK_SH | LOCK_NB));
            $steps[] = 'write';

            return fwrite($handle, $bytes);
        };

        try {
            self::assertSame(3, $this->writer()->appendNext('two', 'start', [])->seq);
            self::assertSame(['scan', 'write'], $steps);
            self::assertTrue(flock($other, LOCK_SH | LOCK_NB));
        } finally {
            CountingFile::$onRead = null;
            CountingFile::$onWrite = null;
            fclose($other);
        }
    }

    public function testBothWritersRefreshTheTailAfterACompetingAppend(): void
    {
        foreach ([false, true] as $v2) {
            file_put_contents($this->file, '');
            $make = fn () => new FileEventStore($this->file, deltaLists: ['snapshot' => ['items']], writeV2: $v2);
            $left = $make();
            $right = $make();
            $payload = ['items' => [str_repeat('item', 1000)]];
            $left->appendNext('one', 'snapshot', $payload);
            self::assertSame(2, $left->nextSeq());
            self::assertSame(2, $right->nextSeq());
            $left->replayWithoutPayload('snapshot', 'one');
            self::assertSame(2, $right->appendNext('two', 'other', [])->seq);
            self::assertSame(3, $left->appendNext('one', 'snapshot', $payload)->seq);
            self::assertSame(4, $right->appendNext('one', 'snapshot', $payload)->seq);
            self::assertSame([1, 3, 4], array_column($left->replay('one'), 'seq'));
            self::assertEquals($make()->replayAll(), $right->replayAll());
            self::assertSame([$payload, $payload, $payload], array_column($make()->replay('one'), 'payload'));
            if ($v2) {
                self::assertSame('delta', $this->lastMode());
            } else {
                self::assertStringNotContainsString('"codec"', file_get_contents($this->file));
            }
        }
    }

    public function testNumberingSeparatesAValidFinalRowAndRefusesMalformedJsonWithoutWriting(): void
    {
        foreach ([false, true] as $v2) {
            $last = rtrim($this->row('one', 14, 'import'));
            file_put_contents($this->file, $last);
            $store = new FileEventStore($this->file, writeV2: $v2);
            self::assertSame(15, $store->nextSeq());
            self::assertSame(15, $store->appendNext('one', 'next', [])->seq);
            self::assertStringStartsWith($last . "\n", file_get_contents($this->file));
            self::assertSame([14, 15], array_column($store->replay('one'), 'seq'));

            file_put_contents($this->file, '{"seq":', FILE_APPEND);
            $before = file_get_contents($this->file);
            try {
                $store->appendNext('one', 'must-fail', []);
                self::fail('A malformed tail cannot supply a sequence.');
            } catch (\JsonException) {
                self::assertSame($before, file_get_contents($this->file));
            }
        }
    }

    public function testShortWritesAreCompletedUnderTheExclusiveLock(): void
    {
        $store = $this->writer();
        $calls = 0;
        $other = fopen($this->file, 'a+');
        CountingFile::$onWrite = static function ($handle, string $bytes) use ($other, &$calls): int {
            self::assertFalse(flock($other, LOCK_SH | LOCK_NB));
            ++$calls;

            return ($calls % 2) === 0 ? 0 : fwrite($handle, substr($bytes, 0, 57));
        };

        try {
            $event = new Event('one', 'snapshot', ['items' => [str_repeat('λ', 700)]], 1, null);
            $store->append($event);
            self::assertGreaterThan(10, $calls);
            self::assertEquals([$event], (new FileEventStore($this->file))->replay('one'));
        } finally {
            CountingFile::$onWrite = null;
            fclose($other);
        }
    }

    public function testFailedWritesFlushesAndWrongSizesInvalidateTheRead(): void
    {
        foreach (['zero', 'flush', 'size'] as $failure) {
            file_put_contents($this->file, '');
            $store = $this->writer();
            $items = ['items' => [str_repeat('a', 2000)]];
            $store->append(new Event('one', 'snapshot', $items, 1, null));
            $saved = file_get_contents($this->file);
            CountingFile::$onWrite = match ($failure) {
                'zero' => static fn (): int => 0,
                'size' => static fn ($handle, string $bytes): int => \strlen($bytes),
                default => null,
            };
            CountingFile::$flush = $failure !== 'flush';

            try {
                $store->append(new Event('one', 'snapshot', $items, 2, null));
                self::fail('A failed append must not be acknowledged.');
            } catch (\RuntimeException $error) {
                self::assertStringContainsString('event log write', $error->getMessage());
            } finally {
                CountingFile::$onWrite = null;
                CountingFile::$flush = true;
            }
            file_put_contents($this->file, $saved);
            $store->append(new Event('one', 'snapshot', $items, 3, null));
            self::assertSame('literal', $this->lastMode());
        }
    }

    private function writer(): FileEventStore
    {
        $policy = ['snapshot' => ['items']];

        return new FileEventStore($this->path, $policy, $policy, true);
    }

    private function lastMode(): string
    {
        $lines = file($this->file);

        return json_decode($lines[array_key_last($lines)], true, flags: JSON_THROW_ON_ERROR)['codec']['items']['mode'];
    }

    public function testARepeatedReplayHandsTheSameEventsWithoutReadingTheLogAgain(): void
    {
        $this->seed(['A' => 40, 'B' => 40]);
        $store = new FileEventStore($this->path);

        CountingFile::$read = 0;
        $first = $store->replay('A');
        $whole = CountingFile::$read;

        CountingFile::$read = 0;
        $again = $store->replay('A');

        self::assertSame(3 * filesize($this->file), $whole, 'one decode between two bounded byte checks');
        self::assertCount(40, $again);
        self::assertSame($first[0], $again[0], 'the same Event objects, not a second decoded copy');
        self::assertLessThan(200, CountingFile::$read, 'only the last line is read again, to recognise the file');
    }

    public function testWhatAnotherInstanceAppendsIsReadFromWhereTheLastReadEnded(): void
    {
        $this->seed(['A' => 30, 'B' => 30]);
        $store = new FileEventStore($this->path);
        $store->replay('A');
        $before = filesize($this->file);

        $other = new FileEventStore($this->file);
        $other->append(new Event('A', 'late', ['n' => 1], $other->nextSeq()));
        $other->append(new Event('B', 'late', ['n' => 2], $other->nextSeq()));
        clearstatcache();

        CountingFile::$read = 0;
        $replayed = $store->replay('A');

        self::assertEquals((new FileEventStore($this->file))->replay('A'), $replayed);
        self::assertSame('late', $replayed[\count($replayed) - 1]->type);
        // The stream buffer reads ahead: the last line's check pulls the tail too, and the seek reads it again.
        self::assertLessThanOrEqual(2 * (200 + filesize($this->file) - $before), CountingFile::$read, 'the last line and what was appended — not the log');
        self::assertLessThan($before / 4, CountingFile::$read);
        self::assertSame(63, $store->nextSeq(), 'the next seq counts what another instance appended');
    }

    public function testAnEventAppendedOutOfSeqOrderIsSortedLikeAFreshReplay(): void
    {
        $this->seed(['A' => 5]);
        $store = new FileEventStore($this->path);
        $store->replay('A');

        (new FileEventStore($this->file))->append(new Event('A', 'early', [], 3));

        $replayed = $store->replay('A');

        self::assertEquals((new FileEventStore($this->file))->replay('A'), $replayed);
        self::assertSame([1, 2, 3, 3, 4, 5], array_map(static fn (Event $e): int => $e->seq, $replayed));
    }

    public function testAFileReplacedAtTheSamePathIsReadFromTheStart(): void
    {
        $this->seed(['A' => 5]);
        $store = new FileEventStore($this->path);
        $store->replay('A');

        // Written beside it and renamed over it: a different inode for certain, the same size and last line.
        $beside = $this->file . '.new';
        $rows = file($this->file);
        self::assertIsArray($rows);
        $rows[0] = str_replace('"n":0', '"n":9', $rows[0]);
        file_put_contents($beside, implode('', $rows));
        rename($beside, $this->file);

        self::assertSame(9, $store->replay('A')[0]->payload['n']);
    }

    public function testAShorterFileIsReadFromTheStart(): void
    {
        $this->seed(['A' => 10]);
        $store = new FileEventStore($this->path);
        $store->replay('A');

        $rows = file($this->file);
        self::assertIsArray($rows);
        $handle = fopen($this->file, 'r+');
        self::assertIsResource($handle);
        ftruncate($handle, 0);
        fwrite($handle, implode('', \array_slice($rows, 0, 4)));
        fclose($handle);

        self::assertCount(4, $store->replay('A'));
        self::assertSame(5, $store->nextSeq());
    }

    public function testALogWhoseLastReadLineChangedIsReadFromTheStart(): void
    {
        $this->seed(['A' => 10]);
        $store = new FileEventStore($this->path);
        $store->replay('A');

        // Same inode, and longer than what was read — only the last line read tells it is another log.
        $rows = file($this->file);
        self::assertIsArray($rows);
        $rows[9] = str_replace('"n":9', '"n":8', $rows[9]);
        $handle = fopen($this->file, 'r+');
        self::assertIsResource($handle);
        fwrite($handle, implode('', $rows) . $this->row('A', 11, 'extra'));
        fclose($handle);

        $replayed = $store->replay('A');

        self::assertEquals((new FileEventStore($this->file))->replay('A'), $replayed);
        self::assertSame(8, $replayed[9]->payload['n']);
    }

    public function testALastLineWithoutANewlineIsNeverWhereTheNextReadStarts(): void
    {
        $this->seed(['A' => 3]);
        file_put_contents($this->file, rtrim($this->row('A', 4, 'unfinished')), FILE_APPEND);
        $store = new FileEventStore($this->path);

        self::assertCount(4, $store->replay('A'), 'read like before: the line decodes, so it is an event');

        file_put_contents($this->file, "\n" . $this->row('A', 5, 'after'), FILE_APPEND);

        self::assertEquals((new FileEventStore($this->file))->replay('A'), $store->replay('A'));
        self::assertCount(5, $store->replay('A'), 'the unfinished line is not counted twice');
    }

    public function testAnAppendAfterAnUnfinishedLineFailsForEveryReaderAlike(): void
    {
        $this->seed(['A' => 3]);
        file_put_contents($this->file, rtrim($this->row('A', 4, 'unfinished')), FILE_APPEND);
        $store = new FileEventStore($this->path);
        $store->replay('A');

        // The next append lands on the unfinished line: the log now holds one line that is two events.
        (new FileEventStore($this->file))->append(new Event('A', 'after', [], 5));

        try {
            (new FileEventStore($this->file))->replay('A');
            self::fail('a fresh reader cannot decode the merged line');
        } catch (\JsonException) {
        }
        $this->expectException(\JsonException::class);
        $store->replay('A');
    }

    public function testAnotherStreamReplacesTheKeptOne(): void
    {
        $this->seed(['A' => 5, 'B' => 5]);
        $store = new FileEventStore($this->path);
        $store->replay('A');
        $store->replay('B');

        (new FileEventStore($this->file))->append(new Event('A', 'late', [], 11));

        self::assertEquals((new FileEventStore($this->file))->replay('A'), $store->replay('A'));
        self::assertEquals((new FileEventStore($this->file))->replay('B'), $store->replay('B'));
    }

    public function testNextSeqAloneRemembersWhereItStopped(): void
    {
        $this->seed(['A' => 50]);
        $store = new FileEventStore($this->path);
        self::assertSame(51, $store->nextSeq());

        (new FileEventStore($this->file))->append(new Event('A', 'late', [], 51));

        CountingFile::$read = 0;
        self::assertSame(52, $store->nextSeq());
        self::assertLessThan(400, CountingFile::$read);
    }

    /**
     * Interleaved appends by other instances and replays of two streams, against a fresh instance at every
     * step — including seqs appended out of order.
     */
    public function testInterleavedAppendsAndReplaysAlwaysMatchAFreshInstance(): void
    {
        mt_srand(1045);
        $store = new FileEventStore($this->path);
        $seq = 0;
        for ($step = 0; $step < 300; ++$step) {
            $stream = mt_rand(0, 2) === 0 ? 'B' : 'A';
            $action = mt_rand(0, 3);
            if ($action === 0) {
                $writer = mt_rand(0, 1) === 0 ? $store : new FileEventStore($this->file);
                $next = mt_rand(0, 9) === 0 ? max(1, $seq - 2) : ++$seq;
                $writer->append(new Event($stream, 'e' . $step, ['step' => $step], $next));
            } elseif ($action === 1) {
                self::assertSame((new FileEventStore($this->file))->nextSeq(), $store->nextSeq(), "nextSeq at step {$step}");
            } else {
                self::assertEquals((new FileEventStore($this->file))->replay($stream), $store->replay($stream), "replay {$stream} at step {$step}");
            }
        }
    }

    /**
     * Two replays of the same stream share one decoded copy: holding both costs what holding one does.
     */
    public function testHoldingTwoReplaysCostsOneCopy(): void
    {
        $rows = '';
        for ($i = 1; $i <= 1500; ++$i) {
            $rows .= $this->row('A', $i, str_repeat('r', 2000));
        }
        file_put_contents($this->file, $rows);
        $store = new FileEventStore($this->file);

        $base = memory_get_usage();
        $first = $store->replay('A');
        $one = memory_get_usage() - $base;
        $second = $store->replay('A');
        $two = memory_get_usage() - $base;

        self::assertCount(1500, $first);
        self::assertCount(1500, $second);
        self::assertLessThan($one * 1.1, $two, sprintf('one copy %.1f MB, two replays held %.1f MB', $one / 1048576, $two / 1048576));
    }

    /**
     * The opening of a stream is read without the stream (greenhouse evidence/1045 §3): `first()` stops at its row.
     */
    public function testFirstReadsOnlyAsFarAsTheEventItAnswers(): void
    {
        $rows = $this->row('A', 1, 'opened', ['by' => 'a']);
        $upTo = \strlen($rows);
        for ($i = 2; $i <= 400; ++$i) {
            $rows .= $this->row('A', $i, 'said', ['text' => str_repeat('w', 1000)]);
        }
        file_put_contents($this->file, $rows);
        $store = new FileEventStore($this->path);

        CountingFile::$read = 0;
        $opening = $store->first('A', 'opened');

        self::assertSame(['by' => 'a'], $opening?->payload);
        // The stream buffer reads ahead in chunks of 8 KiB; the log is ~400 KiB.
        self::assertLessThanOrEqual(2 * ($upTo + 8192), CountingFile::$read, 'both the search and verification stop at the opening chunk');

        CountingFile::$read = 0;
        self::assertNull($store->first('A', 'closed'));
        self::assertSame(2 * filesize($this->file), CountingFile::$read, 'an absent type requires a full search and verification');
    }

    /**
     * `first()` stops early, so it cannot say where the log ends: the remembered read stays as it was.
     */
    public function testFirstLeavesTheRememberedReadAsItWas(): void
    {
        $this->seed(['A' => 30, 'B' => 30]);
        $store = new FileEventStore($this->path);
        $kept = $store->replay('A');

        $store->first('B', 'seeded');
        CountingFile::$read = 0;
        $again = $store->replay('A');

        self::assertSame($kept[0], $again[0], 'still the kept copy');
        self::assertLessThan(200, CountingFile::$read, 'and still only the last line is read to recognise the file');
        self::assertSame(61, $store->nextSeq());
    }

    /**
     * What the check that only wanted an opener used to cost: a whole decoded stream. `first()` holds one row.
     */
    public function testFirstHoldsOneRowNotTheStream(): void
    {
        $rows = $this->row('A', 1, 'opened', ['by' => 'a']);
        for ($i = 2; $i <= 1500; ++$i) {
            $rows .= $this->row('A', $i, 'said', ['text' => str_repeat('r', 2000)]);
        }
        file_put_contents($this->file, $rows);

        $base = memory_get_usage();
        $opening = (new FileEventStore($this->file))->first('A', 'opened');
        $held = memory_get_usage() - $base;

        self::assertNotNull($opening);
        self::assertLessThan(64 * 1024, $held, sprintf('first() held %.1f KB of a %.1f MB stream', $held / 1024, filesize($this->file) / 1048576));
    }

    public function testFailedCatchUpNeverExposesAnUncommittedTailAndReleasesTheLock(): void
    {
        $this->seed(['A' => 2]);
        $store = new FileEventStore($this->path);
        $before = $store->replay('A');
        $baseline = file_get_contents($this->file);
        file_put_contents($this->file, $this->row('A', 3, 'discarded') . '{', FILE_APPEND);
        try {
            $store->nextSeq();
            self::fail('the invalid tail must be reported');
        } catch (\JsonException) {
            self::assertCount(2, $before);
        }

        $writer = fopen($this->file, 'r+');
        self::assertIsResource($writer);
        try {
            self::assertTrue(flock($writer, LOCK_EX | LOCK_NB));
            ftruncate($writer, 0);
            fwrite($writer, $baseline . $this->row('A', 3, 'corrected'));
        } finally {
            fclose($writer);
        }
        self::assertSame(['seeded', 'seeded', 'corrected'], array_column($store->replay('A'), 'type'));
        self::assertSame(4, $store->nextSeq());
    }

    public function testAnEmptyReadAndBlankLinesStillTrackExternalAppends(): void
    {
        file_put_contents($this->file, '');
        $store = new FileEventStore($this->path);
        self::assertSame([], $store->replay('A'));
        file_put_contents($this->file, "\n \t \n" . $this->row('A', 9, 'started') . "\n", FILE_APPEND);
        self::assertSame(10, $store->nextSeq());
        self::assertSame('started', $store->replay('A')[0]->type);
        self::assertSame('started', $store->first('A', 'started')?->type);
    }

    public function testProjectionAndListingsDoNotReplaceTheSharedCompleteRead(): void
    {
        $this->seed(['A' => 40, 'B' => 40]);
        $store = new FileEventStore($this->path, ['snapshot' => ['items']]);
        $payload = ['items' => [['nested' => ['id' => 1]]]];
        $writer = new FileEventStore($this->file);
        $writer->append(new Event('A', 'snapshot', $payload, 81, null));

        $projected = $store->replayWithoutPayload('snapshot', 'A');
        self::assertSame([], $projected['A'][40]->payload);
        CountingFile::$read = 0;
        $complete = $store->replay('A');
        self::assertLessThan(200, CountingFile::$read);
        self::assertSame($projected['A'][0], $complete[0]);
        self::assertSame($payload, $complete[40]->payload);

        $writer->append(new Event('A', 'snapshot', $payload, 81, null));
        $writer->append(new Event('A', 'early', ['v' => true], 3, null));
        self::assertSame(82, $store->nextSeq());
        self::assertSame(['A', 'B'], $store->streams());
        self::assertCount(43, $store->replayAll()['A']);
        self::assertSame([], $store->replayWithoutPayload('snapshot')['A'][41]->payload);

        CountingFile::$read = 0;
        $after = $store->replay('A');
        self::assertLessThan(200, CountingFile::$read);
        self::assertEquals($writer->replay('A'), $after);
        self::assertSame($complete[40], $after[41]);
        self::assertSame($payload, $after[42]->payload);
    }

    public function testAProjectedReadOnlyServesItsOwnProjection(): void
    {
        $this->seed(['A' => 30]);
        $store = new FileEventStore($this->path);
        $first = $store->replayWithoutPayload('seeded', 'A');
        self::assertSame([], $first['A'][0]->payload);
        CountingFile::$read = 0;
        self::assertSame($first, $store->replayWithoutPayload('seeded', 'A'));
        self::assertLessThan(200, CountingFile::$read);
        self::assertSame(['n' => 0], $store->replayWithoutPayload('other', 'A')['A'][0]->payload);
        $full = $store->replay('A');
        self::assertEquals((new FileEventStore($this->file))->replay('A'), $full);
        self::assertSame([], $store->replayWithoutPayload('seeded', 'A')['A'][0]->payload);
        self::assertSame($full, $store->replay('A'));
    }

    public function testReplacingTheLogReleasesThePoolEvenWhenTheLastLineMatches(): void
    {
        $event = $this->row('A', 1, 'snapshot', ['items' => ['value']]);
        file_put_contents($this->file, $event);
        $store = new FileEventStore($this->path, ['snapshot' => ['items']]);
        $store->replay('A');
        $last = new \ReflectionProperty($store, 'last');
        $pool = new \ReflectionProperty($last->getValue($store), 'payloads');
        $old = \WeakReference::create($pool->getValue($last->getValue($store)));
        self::assertNotNull($old->get());

        file_put_contents($this->file . '.new', $event);
        rename($this->file . '.new', $this->file);
        self::assertSame(['value'], $store->replay('A')[0]->payload['items']);
        self::assertNull($old->get());

        $new = \WeakReference::create($pool->getValue($last->getValue($store)));
        file_put_contents($this->file, rtrim($event));
        self::assertCount(1, $store->replay('A'));
        self::assertNull($new->get());
        self::assertNull($last->getValue($store));
    }

    public function testAWriterDoesNotWaitForDiscoveryProjectionOrReplay(): void
    {
        $this->seed(['A' => 3]);
        $reader = new FileEventStore($this->path);
        $other = fopen($this->file, 'r+');
        self::assertIsResource($other);
        try {
            foreach ([
                $reader->streams(...),
                $reader->replayAll(...),
                fn () => $reader->replayWithoutPayload('seeded'),
                fn () => $reader->replay('A'),
                fn () => $reader->first('A', 'seeded'),
            ] as $read) {
                CountingFile::$onRead = static function () use ($other): void {
                    self::assertTrue(flock($other, LOCK_SH | LOCK_NB), 'a second reader can enter');
                    flock($other, LOCK_UN);
                    $start = hrtime(true);
                    self::assertTrue(flock($other, LOCK_EX | LOCK_NB), 'only the snapshot boundary needs the lock');
                    self::assertLessThan(10_000_000, hrtime(true) - $start);
                    flock($other, LOCK_UN);
                };
                $read();
                self::assertNull(CountingFile::$onRead, 'the control ran while the reader held the file');
                self::assertTrue(flock($other, LOCK_EX | LOCK_NB), 'writers can enter when the read returns');
                flock($other, LOCK_UN);
            }
        } finally {
            CountingFile::$onRead = null;
            fclose($other);
        }
    }

    public function testAnAppendBetweenTheBoundaryAndTheFirstRecordBelongsToTheNextRead(): void
    {
        foreach (['replay', 'projected', 'all', 'streams', 'first', 'next'] as $route) {
            $this->seed(['A' => 2]);
            $reader = new FileEventStore($this->path);
            CountingFile::$onRead = function () use ($route): void {
                $writer = new FileEventStore($this->file);
                self::assertSame(3, $writer->appendNext($route === 'streams' ? 'B' : 'A', 'late', [])->seq);
            };
            match ($route) {
                'replay' => self::assertCount(2, $reader->replay('A')),
                'projected' => self::assertCount(2, $reader->replayWithoutPayload('seeded')['A']),
                'all' => self::assertCount(2, $reader->replayAll()['A']),
                'streams' => self::assertSame(['A'], $reader->streams()),
                'first' => self::assertNull($reader->first('A', 'late')),
                'next' => self::assertSame(3, $reader->nextSeq()),
            };
            self::assertNull(CountingFile::$onRead);
            self::assertSame(4, $reader->nextSeq());
        }
    }

    public function testChangingTheSnapshotFailsClosedEvenWithTheSameSizeAndLastLine(): void
    {
        $reader = new FileEventStore($this->path);
        $first = $this->row('A', 1, 'before');
        $last = $this->row('A', 2, 'end');
        $updated = $this->row('A', 1, 'edited') . $last;
        foreach (['overwrite', 'truncate', 'replace'] as $fault) {
            file_put_contents($this->file, $first . $last);
            CountingFile::$onSeek = function () use ($fault, $updated): void {
                if ($fault === 'replace') {
                    file_put_contents($this->file . '.new', $updated);
                    rename($this->file . '.new', $this->file);
                } else {
                    file_put_contents($this->file, $fault === 'overwrite' ? $updated : '');
                }
            };
            try {
                $reader->replayAll();
                self::fail('An invalid snapshot was published.');
            } catch (\RuntimeException) {
                self::assertNull(CountingFile::$onSeek);
                self::assertNull((new \ReflectionProperty($reader, 'last'))->getValue($reader));
            }
            file_put_contents($this->file, $updated);
            self::assertSame(['edited', 'end'], array_column($reader->replay('A'), 'type'));
        }
    }

    public function testTheResumptionLineCannotChangeWhileVisitingTheNewTail(): void
    {
        $first = $this->row('A', 1, 'before');
        $tail = $this->row('A', 2, 'end');
        $edited = $this->row('A', 1, 'edited') . $tail;
        file_put_contents($this->file, $first);
        $reader = new FileEventStore($this->path);
        self::assertCount(1, $reader->replay('A'));
        file_put_contents($this->file, $tail, \FILE_APPEND);
        // The first seek checks the old line under lock. Change the anchor
        // after decoding the new tail, just as verification starts.
        CountingFile::$onSeek = function () use ($edited): void {
            CountingFile::$onSeek = function () use ($edited): void {
                file_put_contents($this->file, $edited);
            };
        };
        try {
            $reader->replay('A');
            self::fail('A resumed replay accepted a changed anchor.');
        } catch (\RuntimeException $error) {
            self::assertStringContainsString('changed', $error->getMessage());
            self::assertNull(CountingFile::$onSeek);
        }
        self::assertSame(['edited', 'end'], array_column($reader->replay('A'), 'type'));
    }

    public function testAnEarlyResultStillVerifiesTheBytesItConsumed(): void
    {
        $this->seed(['A' => 3]);
        $reader = new FileEventStore($this->path);
        CountingFile::$onSeek = function (): void {
            $bytes = file_get_contents($this->file);
            file_put_contents($this->file, str_replace('seeded', 'edited', $bytes));
        };
        try {
            $reader->first('A', 'seeded');
            self::fail('An overwritten opener was returned.');
        } catch (\RuntimeException $error) {
            self::assertSame('Event log changed during replay.', $error->getMessage());
        }
        self::assertNull(CountingFile::$onSeek);
        self::assertSame(1, $reader->first('A', 'edited')?->seq);
    }

    public function testFirstOfAMissingLogIsNull(): void
    {
        self::assertNull((new FileEventStore($this->file . '.missing'))->first('A', 'opened'));
    }

    /**
     * @param array<string, int> $streams stream id → how many events, interleaved one of each in turn
     */
    private function seed(array $streams): void
    {
        $rows = '';
        $seq = 0;
        $counts = array_fill_keys(array_keys($streams), 0);
        while (array_sum($counts) < array_sum($streams)) {
            foreach ($streams as $id => $total) {
                if ($counts[$id] < $total) {
                    $rows .= $this->row((string) $id, ++$seq, 'seeded', ['n' => $counts[$id]++]);
                }
            }
        }
        file_put_contents($this->file, $rows);
    }

    /**
     * @param array<string, mixed>|null $payload
     */
    private function row(string $stream, int $seq, string $type, ?array $payload = null): string
    {
        return json_encode(['stream_id' => $stream, 'type' => $type, 'payload' => $payload ?? ['n' => $seq], 'seq' => $seq, 'recorded_at' => null], JSON_THROW_ON_ERROR) . "\n";
    }
}

/**
 * A pass-through stream wrapper over a real file that counts the bytes read through it — the instrument that
 * says whether a call read the log again. `counting:///tmp/x` is `/tmp/x`.
 */
final class CountingFile
{
    public const SCHEME = 'counting';

    public static int $read = 0;

    public static ?\Closure $onRead = null;
    public static ?\Closure $onSeek = null;
    public static ?\Closure $onWrite = null;
    public static bool $flush = true;

    /** @var resource|null */
    public $context;

    /** @var resource */
    private $handle;

    public static function register(): void
    {
        if (!\in_array(self::SCHEME, stream_get_wrappers(), true)) {
            stream_wrapper_register(self::SCHEME, self::class);
        }
    }

    public function stream_open(string $path, string $mode): bool
    {
        $handle = fopen(self::real($path), $mode);
        if ($handle === false) {
            return false;
        }
        $this->handle = $handle;

        return true;
    }

    public function stream_read(int $count): string|false
    {
        $probe = self::$onRead;
        self::$onRead = null;
        if ($probe !== null) {
            $probe();
        }
        $bytes = fread($this->handle, $count);
        self::$read += $bytes === false ? 0 : \strlen($bytes);

        return $bytes;
    }

    public function stream_write(string $data): int|false
    {
        return self::$onWrite === null ? fwrite($this->handle, $data) : (self::$onWrite)($this->handle, $data);
    }

    public function stream_eof(): bool
    {
        return feof($this->handle);
    }

    public function stream_seek(int $offset, int $whence): bool
    {
        $probe = self::$onSeek;
        self::$onSeek = null;
        $probe?->__invoke();

        return fseek($this->handle, $offset, $whence) === 0;
    }

    public function stream_tell(): int|false
    {
        return ftell($this->handle);
    }

    public function stream_flush(): bool
    {
        return self::$flush && fflush($this->handle);
    }

    public function stream_lock(int $operation): bool
    {
        return flock($this->handle, $operation);
    }

    public function stream_close(): void
    {
        fclose($this->handle);
    }

    /**
     * @return array<int|string, int>|false
     */
    public function stream_stat(): array|false
    {
        return fstat($this->handle);
    }

    /**
     * @return array<int|string, int>|false
     */
    public function url_stat(string $path, int $flags): array|false
    {
        $real = self::real($path);
        clearstatcache(true, $real);

        return file_exists($real) ? stat($real) : false;
    }

    private static function real(string $path): string
    {
        return substr($path, \strlen(self::SCHEME . '://'));
    }
}
