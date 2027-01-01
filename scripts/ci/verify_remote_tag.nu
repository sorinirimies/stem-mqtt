#!/usr/bin/env nu
# Fail closed if a tag-push release's remote tag has moved or disappeared.
# This check is not atomic with the subsequent API publication; enforce
# immutable/protected release tags on the hosting service as well.
use validate_tag.nu [validate]

export def parse_remote_tag [output: string, tag: string]: nothing -> string {
    validate $tag | ignore
    let ref = $"refs/tags/($tag)"
    let peeled_ref = $"($ref)^{}"
    mut direct = ""
    mut peeled = ""
    for line in ($output | lines | where {|line| $line != "" }) {
        let fields = ($line | split row (char tab))
        if ($fields | length) != 2 or not ($fields.0 =~ '^([0-9a-f]{40}|[0-9a-f]{64})$') {
            error make {msg: "malformed git ls-remote tag result"}
        }
        if $fields.1 == $ref and $direct == "" {
            $direct = $fields.0
        } else if $fields.1 == $peeled_ref and $peeled == "" {
            $peeled = $fields.0
        } else {
            error make {msg: "unexpected or duplicate remote tag ref"}
        }
    }
    if $direct == "" { error make {msg: $"remote tag ($tag) not found"} }
    if $peeled == "" { $direct } else { $peeled }
}

export def check_remote_tag [tag: string, expected: string, remote: string = "origin"] {
    validate $tag | ignore
    if not ($expected =~ '^([0-9a-f]{40}|[0-9a-f]{64})$') {
        error make {msg: "expected release SHA is not a full Git object ID"}
    }
    let ref = $"refs/tags/($tag)"
    let result = (with-env {GIT_TERMINAL_PROMPT: '0'} {
        do { ^git ls-remote --exit-code --tags $remote $ref $"($ref)^{}" } | complete
    })
    if $result.exit_code != 0 { error make {msg: $"could not resolve remote tag ($tag) on ($remote)"} }
    let actual = (parse_remote_tag $result.stdout $tag)
    if $actual != $expected {
        error make {msg: $"remote tag ($tag) resolves to ($actual), expected tested commit ($expected)"}
    }
}

def main [tag: string, expected: string] {
    check_remote_tag $tag $expected
    print $"Remote tag ($tag) still resolves to tested commit ($expected). Tag protection is still required."
}
