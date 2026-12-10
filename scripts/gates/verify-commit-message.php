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
 * verify-commit-message.php — public commit subjects are in English and carry a documented house prefix.
 *
 *   php scripts/gates/verify-commit-message.php --file=PATH
 *   php scripts/gates/verify-commit-message.php --head [--root=DIR]
 *   php scripts/gates/verify-commit-message.php --range=BASE..HEAD [--root=DIR] [--git-dir=DIR]
 *
 * ── WHY ─────────────────────────────────────────────────────────────────────────────────────────
 *
 * CLAUDE.md requires public commit messages in English and CONTRIBUTING.md specifies the prefixes the
 * house uses (`feat:`, `fix:`, `docs:`, `chore:`, `test:`, `ci:`, `build:`, `refactor:`, `perf:`,
 * `style:`, `revert:`, `decision:`, `evidence:`, `decision+evidence:`, `board:`, `lab:`, `frame:`,
 * `measure:`, `decide:`, `close:`, `security:`, `audit:`, or numbered `decision NNNN:` / `evidence NNNN:`).
 * Until now, `.githooks/commit-msg` and `message-gate.yml` checked assistant attribution only. This
 * gate enforces both language and prefix locally in `commit-msg` and in CI over the PR's own commit
 * range, skipping merge commits (greenhouse decisions/0644, step 2 of decisions/0637).
 *
 * ── EXIT CODES (decisions/0229) ─────────────────────────────────────────────────────────────────
 *
 *   0 — every judged commit subject is in English and uses a documented prefix;
 *   1 — at least one subject lacks a documented prefix or uses Spanish;
 *   2 — git or the message file could not be read, or arguments are invalid.
 *
 * THE CONTRACT OF THIS INSTRUMENT (greenhouse decisions/0229):
 *
 * @guards     that public commit subjects are written in English and carry a documented house prefix
 * @fires      commit-msg
 * @refuses    yes
 * @subject-in this-house
 * @enforces   commit-language-english, commit-subject-english, commit-subject-prefix
 * @control    commit-language-english EveryCommitMessageIsEnglishWithADocumentedPrefixTest::testSpanishDiacriticsAndSpanishWordsAreRefused
 * @control    commit-subject-english EveryCommitMessageIsEnglishWithADocumentedPrefixTest::testSpanishDiacriticsAndSpanishWordsAreRefused
 * @control    commit-subject-prefix EveryCommitMessageIsEnglishWithADocumentedPrefixTest::testMissingPrefixIsRefused
 */
const MSG_USAGE = "usage: php scripts/gates/verify-commit-message.php (--file=PATH | --head | --range=BASE..HEAD) [--root=DIR] [--git-dir=DIR]\n";
const MSG_KNOWN_OPTIONS = ['file', 'head', 'range', 'root', 'git-dir'];

/**
 * Allowed subject prefixes, measured against recent history on `main` (decisions/0644).
 * Git-generated merge/revert/fixup/squash subjects are accepted as-is.
 */
const MSG_PREFIX_PATTERN = '/^(?:'
    . '(?:feat|fix|docs|chore|refactor|test|ci|style|perf|build|revert|decision|evidence|decision\+evidence|board|lab|frame|measure|decide|close|security|audit)'
    . '(?:\([a-z0-9._\/+-]+\))?!?: \S'
    . '|(?:decision|evidence)\s+\d{4}(?:\s*\+\s*(?:decision|evidence)\s+\d{4})?(?:\s*\([^)]+\))?: \S'
    . '|Merge\s+(?:pull request|branch)\b'
    . '|Revert\s+"'
    . '|(?:fixup|squash)!\s+\S'
    . ')/';

const MSG_EXEMPT_PATTERN = '/^(?:Merge\s+(?:pull request|branch)\b|Revert\s+"|(?:fixup|squash)!\s+)/';

const MSG_SPANISH_CHARS_PATTERN = '/[áéíóúñüÁÉÍÓÚÑÜ¿¡]/u';

const MSG_SPANISH_WORDS_PATTERN = '/\b(?:'
    . 'el|la|los|las|del|al|para|con|sin|por|que|como|sobre|entre|hacia|desde|pero|cuando|donde|también|según|'
    . 'agrega|agregar|añade|añadir|arregla|arreglar|corrige|corregir|actualiza|actualizar|elimina|eliminar|'
    . 'cierra|cerrar|mide|medir|verifica|verificar|publica|publicar|fusiona|fusionar|cambia|cambiar|'
    . 'nuevo|nueva|nuevos|nuevas|regla|reglas|compuerta|compuertas|prueba|pruebas|evidencia|decisión|casa|ensayo|puerta'
    . ')\b/iu';

$options = [];
foreach (\array_slice($argv, 1) as $argument) {
    $name = str_starts_with($argument, '--') ? explode('=', substr($argument, 2), 2)[0] : '';
    if (! \in_array($name, MSG_KNOWN_OPTIONS, true)) {
        fwrite(\STDERR, "verify-commit-message: unknown argument {$argument}\n" . MSG_USAGE);

        exit(2);
    }

    $options[$name] = explode('=', $argument, 2)[1] ?? '';
}

$modes = array_intersect(['file', 'head', 'range'], array_keys($options));
if (\count($modes) !== 1) {
    fwrite(\STDERR, "verify-commit-message: pass exactly one of --file=PATH, --head, or --range=BASE..HEAD\n" . MSG_USAGE);

    exit(2);
}

$mode = array_values($modes)[0];

if (\array_key_exists('git-dir', $options) && $mode !== 'range') {
    fwrite(\STDERR, "verify-commit-message: --git-dir may only be used with --range\n" . MSG_USAGE);

    exit(2);
}

/**
 * Extract the subject line from a raw commit message file (stripping `#` comments and git scissor lines).
 */
function subjectFromFile(string $contents): string
{
    foreach (preg_split('/\R/', $contents) ?: [] as $line) {
        if (str_starts_with($line, '# ------------------------ >8 ------------------------')) {
            break;
        }
        if (str_starts_with(ltrim($line), '#')) {
            continue;
        }
        $trimmed = trim($line);
        if ($trimmed !== '') {
            return $trimmed;
        }
    }

    return '';
}

/**
 * Reasons a commit subject is rejected, or an empty list when valid.
 *
 * @return list<string>
 */
function subjectProblems(string $subject): array
{
    if ($subject === '') {
        return ['empty commit subject'];
    }

    if (preg_match(MSG_EXEMPT_PATTERN, $subject) === 1) {
        return [];
    }

    $problems = [];

    if (preg_match(MSG_PREFIX_PATTERN, $subject) !== 1) {
        $problems[] = 'missing documented prefix (use feat:, fix:, docs:, chore:, test:, ci:, decision:, evidence:, board:, etc.)';
    }

    // Strip inline code spans so an identifier or filename inside backticks does not trigger the language check.
    $plain = (string) preg_replace('/`[^`]*`/', ' ', $subject);

    if (preg_match(MSG_SPANISH_CHARS_PATTERN, $plain) === 1) {
        $problems[] = 'commit subject contains Spanish diacritics/punctuation — public commit messages must be in English';
    } elseif (preg_match(MSG_SPANISH_WORDS_PATTERN, $plain, $match) === 1) {
        $problems[] = "commit subject contains Spanish word «{$match[0]}» — public commit messages must be in English";
    }

    return $problems;
}

/**
 * Run a git command without lazy-fetching missing objects.
 *
 * @return array{code: int, lines: list<string>}
 */
function runGit(string $command): array
{
    $lines = [];
    $code = 0;
    exec('GIT_NO_LAZY_FETCH=1 ' . $command . ' 2>&1', $lines, $code);

    return ['code' => $code, 'lines' => $lines];
}

/** @var list<array{label: string, subject: string}> */
$subjects = [];

if ($mode === 'file') {
    $path = $options['file'];
    if ($path === '' || ! is_file($path)) {
        fwrite(\STDERR, "verify-commit-message: unreadable message file {$path}\n");

        exit(2);
    }

    $subjects[] = ['label' => basename($path), 'subject' => subjectFromFile((string) file_get_contents($path))];
} else {
    $root = rtrim($options['root'] ?? \dirname(__DIR__, 2), '/');
    if ($root === '' || ! is_dir($root)) {
        fwrite(\STDERR, "verify-commit-message: no readable root at {$root}\n");

        exit(2);
    }

    if ($mode === 'range') {
        $range = $options['range'];
        if ($range === '' || ! str_contains($range, '..')) {
            fwrite(\STDERR, "verify-commit-message: invalid range «{$range}»; expected BASE..HEAD\n");

            exit(2);
        }

        $gitTarget = '-C ' . escapeshellarg($root);
        if (\array_key_exists('git-dir', $options)) {
            $gitDir = rtrim($options['git-dir'], '/');
            if ($gitDir === '' || ! is_dir($gitDir)) {
                fwrite(\STDERR, "verify-commit-message: no readable git-dir at {$gitDir}\n");

                exit(2);
            }
            $gitTarget = '--git-dir=' . escapeshellarg($gitDir);
        }

        $res = runGit(\sprintf('git %s log --no-merges --format=%s %s', $gitTarget, escapeshellarg('%h%x09%s'), escapeshellarg($range)));
        if ($res['code'] !== 0) {
            fwrite(\STDERR, "verify-commit-message: git could not read range {$range} — not measured\n");

            exit(2);
        }

        foreach ($res['lines'] as $line) {
            if ($line === '') {
                continue;
            }
            [$sha, $subject] = array_pad(explode("\t", $line, 2), 2, '');
            $subjects[] = ['label' => $sha, 'subject' => trim($subject)];
        }
    } else {
        $res = runGit(\sprintf('git -C %s log -1 --no-merges --format=%s HEAD', escapeshellarg($root), escapeshellarg('%h%x09%s')));
        if ($res['code'] !== 0) {
            fwrite(\STDERR, "verify-commit-message: git could not read HEAD — not measured\n");

            exit(2);
        }
        foreach ($res['lines'] as $line) {
            if ($line === '') {
                continue;
            }
            [$sha, $subject] = array_pad(explode("\t", $line, 2), 2, '');
            $subjects[] = ['label' => $sha, 'subject' => trim($subject)];
        }
    }
}

$failures = [];
foreach ($subjects as $entry) {
    foreach (subjectProblems($entry['subject']) as $why) {
        $failures[] = [$entry['label'], $entry['subject'], $why];
    }
}

printf("COMMIT MESSAGES — English subjects with documented house prefixes (decisions/0644)\n\n");
printf("  judged %d commit(s) · violations %d\n", \count($subjects), \count($failures));

if ($subjects === []) {
    printf("\nNOTHING TO JUDGE (merge commit or empty range; merges are skipped).\n");

    exit(0);
}

if ($failures === []) {
    printf("\nEVERY COMMIT SUBJECT IS IN ENGLISH AND CARRIES A DOCUMENTED PREFIX.\n");

    exit(0);
}

printf("\nCOMMIT MESSAGE VIOLATIONS:\n\n");
foreach ($failures as [$label, $subject, $why]) {
    printf("  ✗ %-12s %s\n", $label, $why);
    printf("               subject: %s\n", $subject);
}
printf("\nWrite public commit subjects in English with a documented prefix (e.g. feat:, fix:, docs:, chore:, decision:, evidence:).\n");

exit(1);
