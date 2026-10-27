#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: demo/privatefeed/publish-lexicons.sh [--dry-run]

Publish or replace both public schema records using the current goat login.
--dry-run prints the schema records without login, network access, or publication.

Configuration:
  DEMO_SPACE_TYPE       Default: rehab.syndrome.privatefeed
  DEMO_POST_COLLECTION  Default: rehab.syndrome.privatepost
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

space_type="${DEMO_SPACE_TYPE:-rehab.syndrome.privatefeed}"
post_collection="${DEMO_POST_COLLECTION:-rehab.syndrome.privatepost}"
[[ "$space_type" != "$post_collection" ]] || die "The space type and post collection must have different names."
"$goat" syntax nsid check "$space_type" >/dev/null
"$goat" syntax nsid check "$post_collection" >/dev/null

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
umask 077
work_dir="$(mktemp -d)"
trap 'rm -rf -- "$work_dir"' EXIT

jq --arg post "$post_collection" \
    '.id = $post | ."$type" = "com.atproto.lexicon.schema"' \
    "$script_dir/lexicons/post.json" > "$work_dir/post.json"
jq --arg space "$space_type" --arg post "$post_collection" \
    '.id = $space | .defs.main.collections = [$post] | ."$type" = "com.atproto.lexicon.schema"' \
    "$script_dir/lexicons/space.json" > "$work_dir/space.json"

if [[ "$dry_run" == true ]]; then
    jq -s '.' "$work_dir/post.json" "$work_dir/space.json"
    exit 0
fi

if ! publisher_did="$("$goat" xrpc query @pds com.atproto.server.getSession | jq -er '.did | select(type == "string" and startswith("did:"))')"; then
    die "Sign in to the schema publisher account with goat account login, then run this script again."
fi

printf 'Publisher: %s\nRequired DNS TXT records:\n' "$publisher_did"
jq -nr --arg space "$space_type" --arg post "$post_collection" --arg did "$publisher_did" \
    '[$space, $post] | map(split(".") | .[0:-1] | reverse | join(".")) | unique[] | "_lexicon.\(.) TXT \"did=\($did)\""'

# Use XRPC because goat v0.2.7's Lexicon parser does not support draft space types.
for schema in "$work_dir/post.json" "$work_dir/space.json"; do
    printf 'Publishing %s\n' "$(jq -r '.id' "$schema")"
    jq -n --arg repo "$publisher_did" --slurpfile schema "$schema" \
        '{repo: $repo, collection: "com.atproto.lexicon.schema", rkey: $schema[0].id, record: $schema[0]}' |
        "$goat" xrpc procedure @pds com.atproto.repo.putRecord -
done

printf 'Both public schema records were published. Configure the DNS TXT records above before app login.\n'
