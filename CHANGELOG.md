# Changelog

## [0.1.0](https://github.com/getmilpa/event-store/compare/v0.6.0...v0.1.0) (2026-12-19)


### ⚠ BREAKING CHANGES

* EventStoreInterface has a new method, so every implementor must provide replayAll(). The bundled FileEventStore and InMemoryEventStore do.

### Features

* milpa/event-store initial public release ([5d06e7d](https://github.com/getmilpa/event-store/commit/5d06e7dec88d27f771286e14ee318de319335468))
* read mixed event logs and support opt-in adaptive list deltas ([#25](https://github.com/getmilpa/event-store/issues/25)) ([a71e7d3](https://github.com/getmilpa/event-store/commit/a71e7d30e097423049cb5e76fd7afe97ead88f30))
* record event wall-clock observations ([#4](https://github.com/getmilpa/event-store/issues/4)) ([3034be9](https://github.com/getmilpa/event-store/commit/3034be939b9bce689e799c8505c2ffee15c4e090))
* replayAll() replays every stream in a single pass ([1d1dc6c](https://github.com/getmilpa/event-store/commit/1d1dc6cbcbe1c6458ac576b3d14f4d778f3ea6db))
* **store:** answer a stream's first event of a type without replaying the stream ([#13](https://github.com/getmilpa/event-store/issues/13)) ([d8407db](https://github.com/getmilpa/event-store/commit/d8407db44f78ec550bddbc5e4e0513536fe54657))
* stream event listings and add optional projected reads ([#23](https://github.com/getmilpa/event-store/issues/23)) ([2272a71](https://github.com/getmilpa/event-store/commit/2272a712bcdfc4955076c6f5eaa73b135dde4662))


### Performance Improvements

* **store:** number and replay by reading the log a line at a time ([#9](https://github.com/getmilpa/event-store/issues/9)) ([693e935](https://github.com/getmilpa/event-store/commit/693e935d1c5a35a776976fbda794317635f68019))
* **store:** read the log once and share it — later calls read only what was appended ([#11](https://github.com/getmilpa/event-store/issues/11)) ([680b283](https://github.com/getmilpa/event-store/commit/680b283a92d8c29ce2b5a285068c38814e6029e6))


### Miscellaneous Chores

* release 0.1.0 ([c0e7276](https://github.com/getmilpa/event-store/commit/c0e7276dda3af2cb08c18cdc9bb3a688157d3513))

## [0.6.0](https://github.com/getmilpa/event-store/compare/v0.5.0...v0.6.0) (2026-12-19)

### Features

* Read original and versioned JSONL records in the same file. Validate each physical record before replay, filtering or projection. A damaged versioned record raises `CorruptEventException`.
* Configure repeated list fields with `deltaLists`. The writer can store a full value or a bounded delta against a verified base. Records remain self-contained when a delta would save too little or the chain reaches its limit.
* Keep the original write format by default. Enable `writeV2` only after all readers of a shared log have been upgraded. Existing files are never rewritten during the upgrade.

## [0.5.0](https://github.com/getmilpa/event-store/compare/v0.4.0...v0.5.0) (2026-12-18)

### Features

* Enumerate stream IDs one validated row at a time and group bulk replays directly under a shared lock. Equal sequence numbers keep their append order.
* Add `ProjectedReplayInterface` for folds that can omit the payload of one event type. Public replay and the JSONL format remain unchanged.
* Let file readers share repeated list items by stream and field with strict equality checks and a bounded index. The reader drops the index when its cached position becomes invalid.

### Release checks

* Run the reusable release guard on the exact tag returned by the publisher. Continue checking releases published manually.

## [0.4.0](https://github.com/getmilpa/event-store/compare/v0.3.2...v0.4.0) (2026-09-29)


### Features

* **store:** answer a stream's first event of a type without replaying the stream ([#13](https://github.com/getmilpa/event-store/issues/13)) ([d8407db](https://github.com/getmilpa/event-store/commit/d8407db44f78ec550bddbc5e4e0513536fe54657))

## [0.3.2](https://github.com/getmilpa/event-store/compare/v0.3.1...v0.3.2) (2026-09-29)


### Performance Improvements

* **store:** read the log once and share it — later calls read only what was appended ([#11](https://github.com/getmilpa/event-store/issues/11)) ([680b283](https://github.com/getmilpa/event-store/commit/680b283a92d8c29ce2b5a285068c38814e6029e6))

## [0.3.1](https://github.com/getmilpa/event-store/compare/v0.3.0...v0.3.1) (2026-09-29)


### Performance Improvements

* **store:** number and replay by reading the log a line at a time ([#9](https://github.com/getmilpa/event-store/issues/9)) ([693e935](https://github.com/getmilpa/event-store/commit/693e935d1c5a35a776976fbda794317635f68019))

## [0.3.0](https://github.com/getmilpa/event-store/compare/v0.2.0...v0.3.0) (2026-08-19)


### ⚠ BREAKING CHANGES

* EventStoreInterface has a new method, so every implementor must provide replayAll(). The bundled FileEventStore and InMemoryEventStore do.

### Features

* replayAll() replays every stream in a single pass ([1d1dc6c](https://github.com/getmilpa/event-store/commit/1d1dc6cbcbe1c6458ac576b3d14f4d778f3ea6db))

## [0.2.0](https://github.com/getmilpa/event-store/compare/v0.1.0...v0.2.0) (2026-08-18)


### Features

* record event wall-clock observations ([#4](https://github.com/getmilpa/event-store/issues/4)) ([3034be9](https://github.com/getmilpa/event-store/commit/3034be939b9bce689e799c8505c2ffee15c4e090))

## 0.1.0 (2026-07-09)


### Features

* milpa/event-store initial public release ([5d06e7d](https://github.com/getmilpa/event-store/commit/5d06e7dec88d27f771286e14ee318de319335468))


### Miscellaneous Chores

* release 0.1.0 ([c0e7276](https://github.com/getmilpa/event-store/commit/c0e7276dda3af2cb08c18cdc9bb3a688157d3513))
