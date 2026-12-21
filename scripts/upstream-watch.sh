#!/usr/bin/env bash
# Open an issue in this repository when upstream creates a crl-release-*
# branch, pushes to one, or pushes to master. Issues with the upstream-watch
# label record the last reported head of each branch, so the script keeps no
# other state. The first run records the current upstream heads in one closed
# baseline issue instead of reporting every existing branch.
#
# Usage: scripts/upstream-watch.sh
#
# Environment:
#   GH_TOKEN           token that can read the upstream repository and write
#                      issues in this one
#   GITHUB_REPOSITORY  repository to open issues in, as owner/name
#   UPSTREAM           upstream repository, default cockroachdb/pebble
#   ASSIGNEE           GitHub login to assign each new issue to, optional
#   DRY_RUN=1          print the issues instead of opening them
#   ISSUES_FILE        with DRY_RUN, read earlier issue bodies from this file
#                      instead of the repository
set -euo pipefail

upstream=${UPSTREAM:-cockroachdb/pebble}
repo=${GITHUB_REPOSITORY:?set GITHUB_REPOSITORY to owner/name}
label="upstream-watch"
assignee=${ASSIGNEE:-}
dry=${DRY_RUN:-}
max_commits=100

# open_issue TITLE BODY [close]
open_issue() {
  if [[ -n $dry ]]; then
    printf '=== would open%s%s: %s\n%s\n\n' "${3:+ and close}" "${assignee:+ for $assignee}" "$1" "$2"
    return
  fi
  local url args=(--title "$1" --body "$2" --label "$label")
  if [[ -n $assignee ]]; then
    args+=(--assignee "$assignee")
  fi
  url=$(gh issue create -R "$repo" "${args[@]}")
  if [[ -n ${3:-} ]]; then
    gh issue close -R "$repo" "$url" --reason completed >/dev/null
  fi
  echo "opened $url"
}

# Commit subjects are shown in code blocks, so they cannot mention users or
# inject markup.
commit_lines() {
  jq -r '.[] | "\(.sha[0:12]) \(.commit.author.date[0:10]) \(.commit.message | split("\n")[0])"'
}

marker() {
  printf '<!-- upstream-watch head %s=%s -->' "$1" "$2"
}

# The watched branches and their heads, one "name sha" per line. The branch
# list includes each head commit, so this needs no request per branch.
heads=$(gh api --paginate "repos/$upstream/branches?per_page=100" \
  --jq '.[] | select(.name == "master" or (.name | startswith("crl-release-"))) | "\(.name) \(.commit.sha)"' |
  sort)

if [[ -n $dry && -n ${ISSUES_FILE:-} ]]; then
  bodies=$(cat "$ISSUES_FILE")
elif [[ -n $dry ]]; then
  bodies=""
else
  gh label create "$label" -R "$repo" --color 5319e7 --force \
    --description "Changes in the upstream repository" >/dev/null
  bodies=$(gh issue list -R "$repo" --label "$label" --state all --limit 1000 \
    --json number,body --jq 'sort_by(.number) | .[].body')
fi

# The last reported head of each branch, one "name sha" per line. Issues are
# read oldest first, so the last marker of a branch wins.
reported=$(grep -oE '<!-- upstream-watch head [^ =]+=[0-9a-f]{40} -->' <<<"$bodies" |
  sed -E 's/<!-- upstream-watch head ([^ =]+)=([0-9a-f]{40}) -->/\1 \2/' |
  awk '{last[$1] = $2} END {for (b in last) print b, last[b]}' | sort || true)

if [[ -z $reported ]]; then
  body="This closed issue records the upstream heads when watching started.
Later runs open an issue when [$upstream](https://github.com/$upstream)
creates a \`crl-release-*\` branch, pushes to one, or pushes to \`master\`.

\`\`\`
$heads
\`\`\`
"
  while read -r name sha; do
    body+=$'\n'$(marker "$name" "$sha")
  done <<<"$heads"
  open_issue "Upstream watch baseline" "$body" close
  exit 0
fi

# report_push BRANCH OLD NEW
report_push() {
  local branch=$1 old=$2 new=$3 compare status total lines note=""
  if compare=$(gh api "repos/$upstream/compare/$old...$new" 2>/dev/null); then
    status=$(jq -r .status <<<"$compare")
    total=$(jq -r .total_commits <<<"$compare")
    lines=$(jq --argjson limit "$max_commits" '.commits | reverse | .[:$limit]' <<<"$compare" | commit_lines)
    if [[ $status != ahead ]]; then
      note="
The new head is not a descendant of the last reported head (comparison status: $status), so upstream rewrote the branch history."
    fi
  else
    total="unknown"
    lines=""
    note="
The last reported head \`$old\` could not be compared with the new head, so upstream probably rewrote the branch history."
  fi
  local title="Upstream pushed to $branch: ${new:0:12}" count="$total commits"
  [[ $branch == master ]] && title="Upstream master advanced to ${new:0:12}"
  [[ $total == 1 ]] && count="1 commit"
  open_issue "$title" "Upstream [\`$branch\`](https://github.com/$upstream/commits/$branch) moved from \`${old:0:12}\` to \`${new:0:12}\` ($count, newest first, at most $max_commits shown).$note

\`\`\`
${lines:-no commit list available}
\`\`\`

[Compare the changes](https://github.com/$upstream/compare/$old...$new)

$(marker "$branch" "$new")"
}

# report_new BRANCH HEAD
report_new() {
  local branch=$1 sha=$2 line
  line=$(gh api "repos/$upstream/commits/$sha" | jq -s '.' | commit_lines)
  open_issue "Upstream created branch $branch" "Upstream created the release branch [\`$branch\`](https://github.com/$upstream/tree/$branch).

Head commit:

\`\`\`
$line
\`\`\`

Review it for changes that v2 should take.

$(marker "$branch" "$sha")"
}

while read -r name sha; do
  old=$(awk -v b="$name" '$1 == b {print $2}' <<<"$reported")
  if [[ -z $old ]]; then
    report_new "$name" "$sha"
  elif [[ $old != "$sha" ]]; then
    report_push "$name" "$old" "$sha"
  fi
done <<<"$heads"
