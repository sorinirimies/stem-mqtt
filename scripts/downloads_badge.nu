#!/usr/bin/env nu
# Sum the crates.io downloads of every published crate into a shields.io endpoint file.
#   nu scripts/downloads_badge.nu <output.json>
const PUBLISH = ["stem-mqtt-proto" "stem-mqtt-client" "stem-mqtt-broker" "stem-mqtt-client-blocking"]

# Humanise a count: 1639 -> "1.6k".
export def humanise [n: int] {
    if $n >= 1_000_000 { $"(($n / 1_000_000) | math round --precision 1)M" } else if $n >= 1000 { $"(($n / 1000) | math round --precision 1)k" } else { $"($n)" }
}

export def badge [total: int] {
    {schemaVersion: 1, label: "downloads", message: (humanise $total), color: "blue"}
}

def main [out: string] {
    let total = ($PUBLISH | each {|c|
        http get --headers {User-Agent: "stem-mqtt-downloads-badge (github.com/sorinirimies/stem-mqtt)"} $"https://crates.io/api/v1/crates/($c)" | get crate.downloads
    } | math sum)
    badge $total | to json | save --force $out
    print $"($total) downloads across ($PUBLISH | length) crates"
}
