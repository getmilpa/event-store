<?php

/**
 * This file is part of the Milpa Greenhouse — the framework's native house.
 *
 * (c) Rodrigo Vicente - TeamX Agency — https://teamx.agency <hola@teamx.agency>
 *
 * @license Apache-2.0
 *
 * @link    https://github.com/getmilpa/greenhouse
 */

declare(strict_types=1);

/**
 * verify-code-style.php — the PHP you are committing meets the family standard before CI says so.
 *
 *   php scripts/gates/verify-code-style.php [--root=DIR]
 *
 * ── WHY ─────────────────────────────────────────────────────────────────────────────────────────
 *
 * php-cs-fixer ran in CI only, so a commit could pass every local gate and turn the pull request red
 * an hour later. This runs the SAME check CI runs — `php-cs-fixer fix --dry-run` with the committed
 * `.php-cs-fixer.dist.php` — over the staged PHP files only (greenhouse decisions/0639).
 *
 * `--path-mode=intersection` is what keeps it the same check: the files passed are intersected with
 * the config's own finder, so a staged file CI does not judge (today: everything under `scripts/`)
 * is not judged here either. That CI does not check `scripts/` is a separate finding; the family
 * config is not this gate's to change.
 *
 * ── WHAT IT DOES NOT DO ─────────────────────────────────────────────────────────────────────────
 *
 * It reads the WORKING-TREE copy of each staged file. A file staged and then edited again is judged
 * as it is on disk, not as it will be committed; CI judges the commit. It does not fix anything.
 *
 * ── EXIT CODES (decisions/0229) ─────────────────────────────────────────────────────────────────
 *
 *   0 — every staged PHP file meets the standard, or none is staged; 1 — at least one does not (or
 *   has invalid syntax); 2 — it could not measure: `vendor/bin/php-cs-fixer` is missing, git did not
 *   answer, the fixer failed for its own reasons, or an option is unknown. The hook prints a 2 and
 *   lets the commit through, as the house does with what it cannot measure; CI still judges it.
 *
 * THE CONTRACT OF THIS INSTRUMENT (greenhouse decisions/0229):
 *
 * @guards     that the staged PHP files meet the family code standard CI enforces, before the commit leaves the machine
 * @fires      pre-commit
 * @refuses    yes
 * @subject-in this-house
 * @enforces   family-code-style
 * @control    family-code-style StagedCodeMeetsTheFamilyStandardTest::testTheRealFixerWithTheRealConfigRefusesABadFileAndPassesAGoodOne
 */
const FIXER = 'vendor/bin/php-cs-fixer';
const CONFIG = '.php-cs-fixer.dist.php';

/** php-cs-fixer exit bits that are a verdict on the files: 4 invalid syntax, 8 needs fixing. */
const VERDICT_BITS = 4 | 8;

const USAGE = "usage: php scripts/gates/verify-code-style.php [--root=DIR]\n";
const KNOWN_OPTIONS = ['root'];

$options = [];
foreach (\array_slice($argv, 1) as $argument) {
    $name = str_starts_with($argument, '--') ? explode('=', substr($argument, 2), 2)[0] : '';
    if (! \in_array($name, KNOWN_OPTIONS, true)) {
        fwrite(\STDERR, "verify-code-style: unknown argument {$argument}\n" . USAGE);

        exit(2);
    }

    $options[$name] = explode('=', $argument, 2)[1] ?? '';
}

$root = rtrim($options['root'] ?? \dirname(__DIR__, 2), '/');
if ($root === '' || ! is_dir($root)) {
    fwrite(\STDERR, "verify-code-style: no readable root at {$root}\n");

    exit(2);
}

exec('git -C ' . escapeshellarg($root) . ' diff --cached --name-only --diff-filter=ACMR -z 2>/dev/null', $output, $code);
if ($code !== 0) {
    fwrite(\STDERR, "verify-code-style: git could not list the staged files — not measured\n");

    exit(2);
}

$staged = array_values(array_filter(
    explode("\0", implode("\n", $output)),
    static fn (string $path): bool => $path !== '' && (str_ends_with($path, '.php') || str_starts_with($path, 'bin/')),
));

if ($staged === []) {
    echo "verify-code-style · no staged PHP file: nothing to judge\n";

    exit(0);
}

if (! is_file($root . '/' . FIXER) || ! is_file($root . '/' . CONFIG)) {
    fwrite(\STDERR, 'verify-code-style: ' . FIXER . ' or ' . CONFIG . " is missing (run composer install) — code style NOT measured\n");

    exit(2);
}

$command = 'cd ' . escapeshellarg($root) . ' && PHP_CS_FIXER_IGNORE_ENV=1 ' . FIXER
    . ' fix --dry-run --diff --using-cache=no --path-mode=intersection --config=' . CONFIG
    . ' -- ' . implode(' ', array_map('escapeshellarg', $staged)) . ' 2>&1';
exec($command, $report, $fixerCode);

printf("verify-code-style · staged PHP files %d\n", \count($staged));

if ($fixerCode === 0) {
    exit(0);
}

$lines = array_values(array_filter($report, static fn (string $line): bool => preg_match('/^(PHP needs|Current PHP|Ignoring environment|Running analysis|Parallel runner)/', $line) !== 1));

if (($fixerCode & ~VERDICT_BITS) !== 0) {
    fwrite(\STDERR, "verify-code-style: php-cs-fixer failed for its own reasons (exit {$fixerCode}) — code style NOT measured\n");
    fwrite(\STDERR, implode("\n", \array_slice($lines, -15)) . "\n");

    exit(2);
}

echo implode("\n", $lines) . "\n";
printf("\nA STAGED FILE DOES NOT MEET THE FAMILY STANDARD (php-cs-fixer exit %d).\n", $fixerCode);
printf("Fix it with: vendor/bin/php-cs-fixer fix -- <file>, then stage it again.\n");

exit(1);
