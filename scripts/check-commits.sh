#!/usr/bin/env bash

# Copyright 2026 The llm-d Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


# Exit on error
set -e

# Use the first argument as the base, default to upstream/main
BASE_BRANCH=${1:-upstream/main}

# Mirrors the DCO step in .github/workflows/ci-signed-commits.yaml, the source
# of truth for commit requirements. Merge commits from branch updates are not
# checked, and the commit signature is not required.
RANGE="$BASE_BRANCH..HEAD"
COMMITS=$(git rev-list --no-merges "$RANGE")

echo "Checking $(printf '%s' "$COMMITS" | wc -w | tr -d ' ') commits ($RANGE)..."

ERR_DCO=""

for commit in $COMMITS; do
    HASH=$(git rev-parse --short "$commit")
    # tr instead of ${var,,}: macOS ships bash 3.2. --no-show-signature keeps
    # log.showSignature=true from mixing signature text into the output.
    author_email=$(git show -s --no-show-signature --format='%ae' "$commit" | tr '[:upper:]' '[:lower:]')
    trailers=$(git show -s --no-show-signature --format='%(trailers:key=Signed-off-by,valueonly)' "$commit" | tr '[:upper:]' '[:lower:]')

    # A Signed-off-by trailer must carry the author email, compared without
    # regard to case.
    match=0
    while IFS= read -r line; do
        if [[ "$line" =~ ([][A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+) ]] &&
            [ "${BASH_REMATCH[1]}" = "$author_email" ]; then
            match=1
        fi
    done <<<"$trailers"
    [ "$match" -eq 1 ] || ERR_DCO="$ERR_DCO $HASH"
done

if [ -z "$ERR_DCO" ]; then
    echo "All commits have a Signed-off-by trailer matching the author email."
    exit 0
fi
echo "Missing Signed-off-by matching the commit author email:$ERR_DCO"
echo ""
echo "To fix, use: git rebase --exec 'git commit --amend --no-edit -s' $BASE_BRANCH"
exit 1
