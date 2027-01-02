#!/usr/bin/env nu
# The checked-in Blood manifest is what a released consumer fetches; local staging links a shared
# library beside the package instead. Both shapes are derived here so the drift check compares like
# with like and the two can never disagree about symbols, C sources or libraries.

# The manifest rewritten to link `vendor/libmqtt_blood_facade.so` instead of the published archive.
export def vendor_manifest [text: string]: nothing -> string {
    let without_archive = ($text | lines | where {|line| not (($line | str trim) | str starts-with 'archives:') })
    let staged = ($without_archive | each {|line|
        if (($line | str trim) | str starts-with 'libs:') {
            [$line ($line | str replace --regex 'libs: \[.*\]' 'lib_dirs: ["vendor"]')]
        } else {
            [$line]
        }
    } | flatten | str join (char nl))
    if ($staged | str contains 'archives:') {
        error make {msg: "vendored manifest still downloads a native archive"}
    }
    $staged
}
