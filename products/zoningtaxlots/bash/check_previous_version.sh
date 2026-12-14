#!/bin/bash
# Stops the build before loading data if we'd compare against the wrong month.
# VERSION_PREV is the newest version in publish/. If last month was never
# published, it quietly points two months back instead (issue #1727).
#
# Skipping a month on purpose? Set the version to compare against in the recipe,
# quoted so YAML keeps it a string, and this check is skipped:
#   env:
#     VERSION_PREV: "2026-10-01"
source ../../bash/utils.sh
set_error_traps

recipe_file=$1

manual_prev=$(yq '.env.VERSION_PREV // ""' "$recipe_file")
if [[ -n "$manual_prev" ]]; then
    echo "VERSION_PREV set by hand to $manual_prev in $recipe_file, skipping the check"
    exit 0
fi

expected_prev=$(date -d "$VERSION -1 month" +%Y-%m-%d)
if [[ "$VERSION_PREV" != "$expected_prev" ]]; then
    echo "::error::Building $VERSION, so the previous version should be $expected_prev, but the newest published ZTL is ${VERSION_PREV:-missing}. Check that $expected_prev was promoted from draft to publish. If that month was skipped on purpose, set VERSION_PREV under env: in $recipe_file."
    exit 1
fi

echo "Comparing $VERSION against $VERSION_PREV"
