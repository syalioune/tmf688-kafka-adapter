#!/usr/bin/env bash
# Prints the body of one CHANGELOG.md section: scripts/changelog-section.sh <version|Unreleased>
# Fails when the section is missing or empty.
set -euo pipefail

version=${1:?usage: $0 <version|Unreleased>}
changelog=$(dirname "$0")/../CHANGELOG.md

awk -v heading="## [$version]" '
    found && (/^## \[/ || /^\[[^]]+\]: /) { exit }
    found { if (NF) { printf "%s%s\n", blanks, $0; blanks = ""; body = 1 } else if (body) { blanks = blanks "\n" } }
    index($0, heading) == 1 { found = 1 }
    END { exit !body }
' "$changelog" || { echo "No content for [$version] in CHANGELOG.md" >&2; exit 1; }
