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
 * A decoded physical record cannot be reconstructed without guessing at its content.
 * Diagnostics identify the broken invariant and never contain recorded values.
 */
final class CorruptEventException extends \RuntimeException
{
}
