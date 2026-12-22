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

use PHPUnit\Framework\TestCase;

/**
 * Release PRs prepare the changelog and version. Maintainers sign the tag after CI passes.
 * Publishing the release triggers the guard.
 */
final class ReleasePleaseNeverSignsOrDowngradesTest extends TestCase
{
    private static function repoRoot(): string
    {
        return \dirname(__DIR__);
    }

    public function testReleasePleaseConfigSkipsGithubRelease(): void
    {
        $path = self::repoRoot() . '/.github/release-please-config.json';
        $config = json_decode((string) file_get_contents($path), true, 512, \JSON_THROW_ON_ERROR);

        self::assertIsArray($config);
        self::assertTrue($config['skip-github-release'] ?? false, 'release-please must not create unsigned tags or GitHub Releases');
        self::assertTrue($config['bump-minor-pre-major'] ?? false);
        self::assertSame('simple', $config['packages']['.']['release-type'] ?? null);
    }

    public function testReleaseWorkflowDispatchesOnDemandAndSkipsReleasePrepCommits(): void
    {
        $path = self::repoRoot() . '/.github/workflows/release.yml';
        $yaml = (string) file_get_contents($path);

        self::assertStringContainsString('workflow_dispatch:', $yaml);
        self::assertMatchesRegularExpression('/paths-ignore:\s*\n\s*-\s*[\'"]CHANGELOG\.md[\'"]/', $yaml);
        self::assertMatchesRegularExpression(
            '/paths-ignore:\s*\n(?:\s*-\s*[\'"][^\'"]+[\'"]\s*\n)+\s*-\s*[\'"]\.github\/\.release-please-manifest\.json[\'"]/',
            $yaml,
        );
        self::assertStringContainsString(
            "github.event_name == 'workflow_dispatch' || (!startsWith(github.event.head_commit.message, 'chore(main): release ')"
            . " && !startsWith(github.event.head_commit.message, 'chore: release '))",
            $yaml,
        );
        self::assertStringNotContainsString('release-guard:', $yaml);
        self::assertStringNotContainsString('uses: ./.github/workflows/release-guard.yml', $yaml);
    }

    public function testReleaseGuardStillListensForPublishedReleases(): void
    {
        $path = self::repoRoot() . '/.github/workflows/release-guard.yml';
        $yaml = (string) file_get_contents($path);

        self::assertMatchesRegularExpression('/^on:\s*\n\s*release:\s*$/m', $yaml);
        self::assertMatchesRegularExpression('/types:\s*\[published\]/', $yaml);
    }
}
