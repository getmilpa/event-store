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

use Milpa\EventStore\EventStoreInterface;
use Milpa\EventStore\InMemoryEventStore;

final class InMemoryEventStoreTest extends EventStoreContractTestCase
{
    protected function createStore(): EventStoreInterface
    {
        return new InMemoryEventStore();
    }
}
