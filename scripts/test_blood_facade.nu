#!/usr/bin/env nu
# Real-socket test of the incomplete, callback-free facade on Blood.
# Usage: nu scripts/test_blood_facade.nu /absolute/path/to/uniffi-bindgen-blood

def run-checked [cmd: string, ...args: string] {
    run-external $cmd ...$args
    if $env.LAST_EXIT_CODE != 0 { error make {msg: $"($cmd) failed with exit ($env.LAST_EXIT_CODE)"} }
}

def main [generator: path] {
    if $nu.os-info.name != "linux" or $nu.os-info.arch != "x86_64" {
        error make {msg: "Blood facade smoke test is currently set up only for Linux x86-64"}
    }
    let root = ($env.FILE_PWD | path dirname)
    let generator = ($generator | path expand)
    if not ($generator | path exists) { error make {msg: $"generator not found: ($generator)"} }
    let fixture = ($root | path join tests bindings blood facade)
    let target = ($root | path join target)
    let lib = ($target | path join debug libmqtt_blood_facade.so)
    print "Blood compiler:"
    run-checked blood -- --version
    print "Generator:"
    run-checked $generator -- --version
    cd $root
    with-env {CARGO_TARGET_DIR: $target, CARGO_PROFILE_DEV_STRIP: "none"} {
        run-checked cargo -- test --locked -p stem-mqtt-blood-facade
        run-checked cargo -- rustc --locked -p stem-mqtt-blood-facade --lib --crate-type cdylib
    }
    let scratch = (^mktemp -d | str trim)
    if $env.LAST_EXIT_CODE != 0 or ($scratch | is-empty) { error make {msg: "could not create scratch directory"} }
    try {
        let package = ($scratch | path join package)
        let vendor = ($package | path join vendor)
        mkdir $vendor
        # Disposable self-signed loopback certificate, only for this test.
        run-checked openssl -- req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -sha256 -nodes -days 1 -subj "/CN=127.0.0.1" -addext "subjectAltName=IP:127.0.0.1" -addext "basicConstraints=critical,CA:FALSE" -keyout ($package | path join key.pem) -out ($package | path join cert.pem)
        # A separate disposable CA issues an mTLS client identity; never reuse
        # these test-only keys or turn off server certificate verification.
        run-checked openssl -- req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -sha256 -nodes -days 1 -subj "/CN=Blood test client CA" -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" -keyout ($package | path join client-ca-key.pem) -out ($package | path join client-ca.pem)
        run-checked openssl -- req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -sha256 -nodes -subj "/CN=blood-client" -keyout ($package | path join client-key.pem) -out ($package | path join client.csr)
        "basicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature\nextendedKeyUsage=clientAuth\n" | save ($package | path join client.ext)
        run-checked openssl -- x509 -req -in ($package | path join client.csr) -CA ($package | path join client-ca.pem) -CAkey ($package | path join client-ca-key.pem) -CAcreateserial -days 1 -sha256 -extfile ($package | path join client.ext) -out ($package | path join client-cert.pem)
        cp ($fixture | path join package.blood) $package
        cp ($fixture | path join lib_tests.blood) $package
        cp $lib $vendor
        run-checked $generator -- $lib --out-dir $package --crate mqtt_blood_facade
        let old_loader = ($env.LD_LIBRARY_PATH? | default "")
        let loader = if $old_loader == "" { $vendor } else { $"($vendor):($old_loader)" }
        cd $package
        with-env {LD_LIBRARY_PATH: $loader, BLOOD_OFFLINE: "1", STEM_DURABLE_BLOOD_DIR: $scratch} {
            let store = ($scratch | path join store)
            # --slowest is reporting only. A case that trips the per-case
            # timeout is listed here with its wall time; reproduce it with
            # `--show-output --slowest 8` and `BLOOD_JOBS=1` to separate
            # scheduling delays from a protocol stall. No retry or timeout
            # change is applied.
            run-checked blood -- --db $store test --slowest 8
            run-checked blood -- --db $store check
            run-checked blood -- --db $store lint
        }
        cd $root
    } catch { |error|
        cd $root
        rm -rf $scratch
        error make $error
    }
    rm -rf $scratch
}
