#!/usr/bin/env bash
set -euo pipefail

usage() {
    cat <<'EOF'
Usage: bash demo/scratchpad/publish-lexicons.sh [--dry-run]

Publish the scratchpad's space and note schemas using the current goat login.
--dry-run prints the schemas without network requests or publication.

Configuration:
  SCRATCHPAD_SPACE_TYPE  Default: com.example.scratchpadspace
  SCRATCHPAD_COLLECTION  Default: com.example.scratchpadnote
  GOAT                   Path to goat; defaults to PATH or ~/go/bin/goat

Requires jq and goat. Use schema identifiers in a namespace that you control.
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
space_type="${SCRATCHPAD_SPACE_TYPE:-com.example.scratchpadspace}"
collection="${SCRATCHPAD_COLLECTION:-com.example.scratchpadnote}"
[[ "$space_type" != "$collection" ]] || die "Use different identifiers for the space and note schemas."
"$goat" syntax nsid check "$space_type" >/dev/null
"$goat" syntax nsid check "$collection" >/dev/null

script_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
umask 077
work_dir="$(mktemp -d)"
trap 'rm -rf -- "$work_dir"' EXIT
jq --arg collection "$collection" \
    '.id = $collection | ."$type" = "com.atproto.lexicon.schema"' \
    "$script_dir/lexicons/note.json" > "$work_dir/note.json"
jq --arg space "$space_type" --arg collection "$collection" \
    '.id = $space | .defs.main.collections = [$collection] | ."$type" = "com.atproto.lexicon.schema"' \
    "$script_dir/lexicons/space.json" > "$work_dir/space.json"
if [[ "$dry_run" == true ]]; then
    jq -s '.' "$work_dir/note.json" "$work_dir/space.json"
    exit 0
fi
if ! publisher_did="$("$goat" xrpc query @pds com.atproto.server.getSession | jq -er '.did | select(type == "string" and startswith("did:"))')"; then
    die "Sign in to the schema publisher account with goat account login, then run this script again."
fi
printf 'Publisher: %s\nRequired DNS TXT records:\n' "$publisher_did"
jq -nr --arg space "$space_type" --arg collection "$collection" --arg did "$publisher_did" \
    '[$space,$collection] | map(split(".") | .[0:-1] | reverse | join(".")) | unique[] | "_lexicon.\(.) TXT \"did=\($did)\""'
for schema in "$work_dir/note.json" "$work_dir/space.json"; do
    printf 'Publishing %s\n' "$(jq -r '.id' "$schema")"
    jq -n --arg repo "$publisher_did" --slurpfile schema "$schema" \
        '{repo:$repo,collection:"com.atproto.lexicon.schema",rkey:$schema[0].id,record:$schema[0]}' |
        "$goat" xrpc procedure @pds com.atproto.repo.putRecord -
done
printf 'Both schemas were published. Configure the DNS TXT records before OAuth login.\n'
