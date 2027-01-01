#!/usr/bin/env nu
# Prepare a disposable pinned generator checkout for CI. No local dev gate
# fetches automatically. Gitea must use the public GitHub URL explicitly.
use blood_gate.nu [GENERATOR_REV verify_generator]

export const GENERATOR_URL = "https://github.com/sorinirimies/uniffi-bindgen-blood.git"

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [output: path, --repository: string = $GENERATOR_URL] {
    let output = ($output | path expand)
    if ($output | path exists) { error make {msg: $"refusing to overwrite ($output)"} }
    # --no-hardlinks permits a local offline test across filesystems as well.
    run-checked git -- clone --quiet --no-checkout --no-hardlinks $repository $output
    run-checked git -- -C $output checkout --quiet --detach $GENERATOR_REV
    verify_generator $output
    print $"Generator checkout pinned to ($GENERATOR_REV): ($output)"
}
