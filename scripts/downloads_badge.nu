#!/usr/bin/env nu
# Download counts of every published package, as shields.io endpoint files.
#   nu scripts/downloads_badge.nu <output-dir>
# Writes <id>.json per package plus downloads.json (total over every package). When a registry
# does not answer, the last published value from the `badges` branch is kept, so a badge
# never goes blank. Maven Central publishes no counts and is not listed.
const RAW = "https://raw.githubusercontent.com/sorinirimies/stem-mqtt/badges"
const UA = {User-Agent: "stem-mqtt-downloads-badge (github.com/sorinirimies/stem-mqtt)"}
const CRATES = ["stem-mqtt-proto" "stem-mqtt-client" "stem-mqtt-broker" "stem-mqtt-client-blocking"]

# Humanise a count: 1639 -> "1.6k".
export def humanise [n: int] {
    if $n >= 1_000_000 { $"(($n / 1_000_000) | math round --precision 1)M" } else if $n >= 1000 { $"(($n / 1000) | math round --precision 1)k" } else { $"($n)" }
}

export def badge [total: int, suffix: string = ""] {
    {schemaVersion: 1, label: "downloads", message: $"(humanise $total)($suffix)", color: "blue", count: $total}
}

# Every package: id (file name), how to count it, and the period the count covers.
export def sources [] {
    let crates = $CRATES | each {|c| {id: $"crates-($c)", suffix: "", url: $"https://crates.io/api/v1/crates/($c)", path: "crate.downloads"} }
    let pypi = ["stem-mqtt-client" "stem-mqtt-broker"] | each {|p| {id: $"pypi-($p)", suffix: "/month", url: $"https://pypistats.org/api/packages/($p)/recent", path: "data.last_month"} }
    let gems = ["stem-mqtt-client" "stem-mqtt-broker"] | each {|g| {id: $"gem-($g)", suffix: "", url: $"https://rubygems.org/api/v1/gems/($g).json", path: "downloads"} }
    [
        ...$crates
        ...$pypi
        {id: "npm-stem-mqtt", suffix: "/year", url: "https://api.npmjs.org/downloads/point/last-year/stem-mqtt", path: "downloads"}
        {id: "nuget-StemMqtt", suffix: "", url: "https://azuresearch-usnc.nuget.org/query?q=packageid:StemMqtt", path: "data.0.totalDownloads"}
        {id: "hex-stem_mqtt", suffix: "", url: "https://hex.pm/api/packages/stem_mqtt", path: "downloads.all"}
        ...$gems
        {id: "pub-stem_mqtt", suffix: "/month", url: "https://pub.dev/api/packages/stem_mqtt/score", path: "downloadCount30Days"}
    ]
}

def fetch [s: record] {
    try {
        $s.path | split row "." | reduce --fold (http get --headers $UA $s.url) {|key, acc|
            if ($key =~ '^\d+$') { $acc | get ($key | into int) } else { $acc | get $key }
        }
    } catch { null }
}

def main [out: string] {
    mkdir $out
    let results = sources | each {|s|
        let n = fetch $s
        if $n != null {
            badge $n $s.suffix | to json | save --force $"($out)/($s.id).json"
            {id: $s.id, count: $n, source: "live"}
        } else {
            # Registry down or rate limited: keep the last published value (and its count).
            let old = try { http get --headers $UA $"($RAW)/($s.id).json" } catch { null }
            if $old != null { $old | to json | save --force $"($out)/($s.id).json" }
            let kept = try { $old | get count } catch { null }
            {id: $s.id, count: $kept, source: (if $old != null { "cached" } else { "missing" })}
        }
    }
    # Headline: every package of every language, live or last known. Periods differ
    # (all-time, last year, last month) because that is what each registry reports.
    let total = $results | get count | where {|c| $c != null } | math sum
    badge $total | to json | save --force $"($out)/downloads.json"
    print ($results | table)
    print $"total ($total)"
}
