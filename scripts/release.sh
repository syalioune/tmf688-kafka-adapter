#!/usr/bin/env bash
# Prepares a release locally: scripts/release.sh 0.0.1 (or 0.1.0-rc.1)
# Creates the release commit, the tag v<version> and the next SNAPSHOT commit. Nothing is pushed.
set -euo pipefail

version=${1:?usage: $0 <version>}
cd "$(dirname "$0")/.."
repository=https://github.com/syalioune/tmf688-kafka-adapter

die() { echo "$1" >&2; exit 1; }

[[ $version =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.]+)?$ && $version != *SNAPSHOT* ]] || die "Not a release version: $version"
[[ $(git branch --show-current) == main ]] || die "Release from main"
[[ -z $(git status --porcelain) ]] || die "The working tree is not clean"
! git rev-parse -q --verify "refs/tags/v$version" >/dev/null || die "Tag v$version already exists"
scripts/changelog-section.sh Unreleased >/dev/null

previous=$(git describe --tags --abbrev=0 --match 'v*' 2>/dev/null || true)
if [[ $previous ]]; then
    link=$repository/compare/$previous...v$version
else
    link=$repository/releases/tag/v$version
fi

awk -v version="$version" -v date="$(date -u +%F)" -v link="$link" -v repository="$repository" '
    $0 == "## [Unreleased]" { print; print ""; print "## [" version "] - " date; next }
    /^\[Unreleased\]: / {
        print "[Unreleased]: " repository "/compare/v" version "...HEAD"
        print "[" version "]: " link
        next
    }
    { print }
' CHANGELOG.md > CHANGELOG.md.tmp
mv CHANGELOG.md.tmp CHANGELOG.md

set_version() {
    ./mvnw -B -q versions:set -DnewVersion="$1" -DgenerateBackupPoms=false
}

set_version "$version"
./mvnw -B -q versions:set-property -Dproperty=project.build.outputTimestamp \
    -DnewVersion="$(date -u +%FT%TZ)" -DgenerateBackupPoms=false
git commit -qam "Release $version"
git tag -a "v$version" -m "Release $version"

# A pre-release keeps working towards the same final version.
if [[ $version == *-* ]]; then
    next=${version%%-*}-SNAPSHOT
else
    next=${version%.*}.$(( ${version##*.} + 1 ))-SNAPSHOT
fi
set_version "$next"
git commit -qam "Start $next"

echo "Release $version prepared. Check it, then publish with:"
echo "  git push --atomic origin main v$version"
