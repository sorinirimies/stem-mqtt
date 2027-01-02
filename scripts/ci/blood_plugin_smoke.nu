#!/usr/bin/env nu
# Prove the one-step Blood install end to end without publishing anything.
#
# Blood only fetches `Ffi.archives` from `https://`, so this harness mints a throwaway CA, serves
# the built archive over local HTTPS and points a throwaway Git mirror of the package at that URL.
# `scripts/test_blood_plugin.nu` then installs the mirror with a stripped environment, so a stale
# pin, a wrong digest or a runtime loader dependency fails here instead of for the first user.
#
# Usage:
#   nu scripts/ci/blood_plugin_smoke.nu --archive target/blood-native/libmqtt_blood_facade-linux-x64.tar.gz
use std/assert
use ../blood_manifest.nu archive_manifest

def run-checked [cmd: string, ...args: string] {
    run-external $cmd -- ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [
    --archive: path           # the .tar.gz built by `blood_native_archive.nu`
    --expected: int = 5       # real-socket cases the consumer suite runs
    --keep                    # leave the scratch tree behind for debugging
] {
    let root = ($env.FILE_PWD | path dirname | path dirname)
    if $archive == null { error make {msg: "pass --archive with the built .tar.gz"} }
    let archive = ($archive | path expand)
    if not ($archive | path exists) { error make {msg: $"archive not found: ($archive)"} }
    for tool in [openssl python3 git] {
        if (which $tool | is-empty) { error make {msg: $"($tool) is needed for the local mirror harness"} }
    }
    let asset = ($archive | path basename)
    let sha = (sha256sum $archive | split row " " | first)
    let scratch = (^mktemp -d | str trim)
    if $env.LAST_EXIT_CODE != 0 or ($scratch | is-empty) { error make {msg: "could not create scratch directory"} }
    let job_file = ($scratch | path join server.job)
    try {
        # Throwaway CA and server certificate for 127.0.0.1; never reused outside this test.
        run-checked openssl -- req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=stem-plugin-smoke-ca -keyout ($scratch | path join ca.key) -out ($scratch | path join ca.pem)
        run-checked openssl -- req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout ($scratch | path join srv.key) -out ($scratch | path join srv.csr)
        "subjectAltName=DNS:localhost,IP:127.0.0.1\n" | save --force ($scratch | path join ext.cnf)
        run-checked openssl -- x509 -req -in ($scratch | path join srv.csr) -CA ($scratch | path join ca.pem) -CAkey ($scratch | path join ca.key) -CAcreateserial -days 1 -extfile ($scratch | path join ext.cnf) -out ($scratch | path join srv.pem)
        cp $archive ($scratch | path join $asset)

        # The server writes its own port, so the harness never guesses it.
        'import http.server, ssl, functools
h = functools.partial(http.server.SimpleHTTPRequestHandler, directory=".")
s = http.server.ThreadingHTTPServer(("127.0.0.1", 0), h)
ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
ctx.load_cert_chain("srv.pem", "srv.key")
s.socket = ctx.wrap_socket(s.socket, server_side=True)
open("port.txt", "w").write(str(s.server_address[1]))
s.serve_forever()' | save --force ($scratch | path join serve.py)
        # `setsid` detaches the server so it outlives this short-lived shell.
        # A Nushell background job keeps the server alive for the consumer run below.
        cd $scratch
        let server = (job spawn { ^python3 serve.py })
        $server | save --force $job_file
        let port_file = ($scratch | path join port.txt)
        mut port = ""
        for _ in 0..200 {
            if ($port_file | path exists) {
                let read = (open --raw $port_file | str trim)
                if $read != "" { $port = $read; break }
            }
            sleep 50ms
        }
        if $port == "" { error make {msg: $"the local HTTPS server did not report a port; see ($scratch)/serve.log"} }
        let url = $"https://localhost:($port)/($asset)"
        # The server must serve the exact bytes the mirror pins, before Blood is involved.
        let fetched = (do { ^curl --silent --show-error --fail --cacert ($scratch | path join ca.pem) $url --output ($scratch | path join downloaded.tar.gz) } | complete)
        if $fetched.exit_code != 0 {
            error make {msg: $"the local HTTPS server did not serve ($url): ($fetched.stderr | str trim)"}
        }
        assert equal (sha256sum ($scratch | path join downloaded.tar.gz) | split row " " | first) $sha

        # A throwaway Git mirror of the package in its released shape, pinned to the served bytes.
        let mirror = ($scratch | path join mirror)
        mkdir ($mirror | path join packages/blood/stem_mqtt)
        cp ($root | path join packages/blood/stem_mqtt mqtt_blood_facade.blood) ($mirror | path join packages/blood/stem_mqtt)
        cp ($root | path join packages/blood/stem_mqtt uniffi_blood_copy.c) ($mirror | path join packages/blood/stem_mqtt)
        cp ($root | path join packages/blood/stem_mqtt uniffi_blood_async_stem_mqtt.c) ($mirror | path join packages/blood/stem_mqtt)
        archive_manifest (open ($root | path join packages/blood/stem_mqtt package.blood) --raw) $url $sha
            | save --force ($mirror | path join packages/blood/stem_mqtt package.blood)
        run-checked git -- -C $mirror init -q
        run-checked git -- -C $mirror -c core.hooksPath=/dev/null add -- packages/blood/stem_mqtt
        run-checked git -- -C $mirror -c core.hooksPath=/dev/null -c user.name=smoke -c user.email=smoke@example.invalid commit -q -m smoke
        run-checked git -- -C $mirror tag v0.0.0-plugin-smoke

        run-checked nu -- ($root | path join scripts test_blood_plugin.nu) --tag v0.0.0-plugin-smoke --repo $"file://($mirror)" --ca-cert ($scratch | path join ca.pem) --expected ($expected | into string)
        print $"✅ archive ($sha) installs from a Git dependency and passes ($expected) real-socket tests with no native-library setup"
    } catch { |error|
        if ($job_file | path exists) { job kill (open --raw $job_file | str trim | into int) }
        cd $root
        if not $keep { rm -rf $scratch }
        error make $error
    }
    if ($job_file | path exists) { job kill (open --raw $job_file | str trim | into int) }
    cd $root
    if $keep { print $"kept: ($scratch)" } else { rm -rf $scratch }
}
