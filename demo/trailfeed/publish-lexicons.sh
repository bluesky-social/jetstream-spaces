#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: demo/trailfeed/publish-lexicons.sh [--dry-run]

Publish or replace all public schema records using the current goat login.
--dry-run prints the schema records without login, network access, or publication.

Configuration:
  TRAILFEED_SPACE_TYPE       Default: rehab.syndrome.trailfeed
  TRAILFEED_ACTIVITY_COLLECTION  Default: rehab.syndrome.trailactivity
  TRAILFEED_CHEER_COLLECTION  Default: rehab.syndrome.trailcheer
  GOAT                  Path to goat; defaults to PATH or ~/go/bin/goat

Requires jq. DNS is not changed or checked. The app does not need to be running.
EOF
}

die() { printf '%s\n' "$*" >&2; exit 1; }

dry_run=false
for arg in "$@"; do
    case "$arg" in
        --dry-run) dry_run=true ;;
        -h|--help) usage; exit 0 ;;
        *) die "Unknown argument: $arg. Use --help for usage." ;;
    esac
done

goat="${GOAT:-$(command -v goat || printf '%s' "$HOME/go/bin/goat")}"
[[ -x "$goat" ]] || die "goat was not found. Set GOAT to its executable path."
command -v jq >/dev/null || die "jq was not found. Install jq before running this script."

space_type="${TRAILFEED_SPACE_TYPE:-rehab.syndrome.trailfeed}"
activity_collection="${TRAILFEED_ACTIVITY_COLLECTION:-rehab.syndrome.trailactivity}"
cheer_collection="${TRAILFEED_CHEER_COLLECTION:-rehab.syndrome.trailcheer}"
[[ "$space_type" != "$activity_collection" && "$space_type" != "$cheer_collection" && "$activity_collection" != "$cheer_collection" ]] || die "The space type, activity collection, and cheer collection must have different names."
"$goat" syntax nsid check "$space_type" >/dev/null
"$goat" syntax nsid check "$activity_collection" >/dev/null
"$goat" syntax nsid check "$cheer_collection" >/dev/null

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
umask 077
work_dir="$(mktemp -d)"
trap 'rm -rf -- "$work_dir"' EXIT

jq --arg activity "$activity_collection" \
    '.id = $activity | ."$type" = "com.atproto.lexicon.schema"' \
    "$script_dir/lexicons/activity.json" > "$work_dir/activity.json"
jq --arg cheer "$cheer_collection" \
    '.id = $cheer | ."$type" = "com.atproto.lexicon.schema"' \
    "$script_dir/lexicons/cheer.json" > "$work_dir/cheer.json"
jq --arg space "$space_type" --arg activity "$activity_collection" --arg cheer "$cheer_collection" \
    '.id = $space | .defs.main.collections = [$activity,$cheer] | ."$type" = "com.atproto.lexicon.schema"' \
    "$script_dir/lexicons/space.json" > "$work_dir/space.json"

if [[ "$dry_run" == true ]]; then
    jq -s '.' "$work_dir/activity.json" "$work_dir/cheer.json" "$work_dir/space.json"
    exit 0
fi

if ! publisher_did="$("$goat" xrpc query @pds com.atproto.server.getSession | jq -er '.did | select(type == "string" and startswith("did:"))')"; then
    die "Sign in to the schema publisher account with goat account login, then run this script again."
fi

printf 'Publisher: %s\nRequired DNS TXT records:\n' "$publisher_did"
jq -nr --arg space "$space_type" --arg activity "$activity_collection" --arg cheer "$cheer_collection" --arg did "$publisher_did" \
    '[$space, $activity, $cheer] | map(split(".") | .[0:-1] | reverse | join(".")) | unique[] | "_lexicon.\(.) TXT \"did=\($did)\""'

# Use XRPC because goat v0.2.7's Lexicon parser does not support draft space types.
for schema in "$work_dir/activity.json" "$work_dir/cheer.json" "$work_dir/space.json"; do
    printf 'Publishing %s\n' "$(jq -r '.id' "$schema")"
    jq -n --arg repo "$publisher_did" --slurpfile schema "$schema" \
        '{repo: $repo, collection: "com.atproto.lexicon.schema", rkey: $schema[0].id, record: $schema[0]}' |
        "$goat" xrpc procedure @pds com.atproto.repo.putRecord -
done

printf 'All public schema records were published. Configure the DNS TXT records above before app login.\n'
