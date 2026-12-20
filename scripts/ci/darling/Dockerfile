FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive \
    PATH=/root/.cargo/bin:/opt/zig:$PATH
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl git xz-utils unzip ca-certificates build-essential clang jq \
    && rm -rf /var/lib/apt/lists/*

# Pin the user-space tools; the release and its debs target Ubuntu noble.
RUN curl -fsSL --retry 3 https://sh.rustup.rs -o /tmp/rustup.sh \
    && sh /tmp/rustup.sh -y --profile minimal --default-toolchain 1.100.1 \
    && rustup target add x86_64-apple-darwin \
    && cargo install cargo-zigbuild --version 0.25.0 --locked \
    && rm /tmp/rustup.sh
RUN curl -fsSL --retry 3 https://ziglang.org/download/0.14.1/zig-x86_64-linux-0.14.1.tar.xz -o /tmp/zig.tar.xz \
    && echo '24aeeec8af16c381934a6cd7d95c807a8cb2cf7df9fa40d359aa884195c4716c  /tmp/zig.tar.xz' | sha256sum -c - \
    && mkdir /opt/zig && tar -xJf /tmp/zig.tar.xz --strip-components=1 -C /opt/zig \
    && rm /tmp/zig.tar.xz
RUN curl -fsSL --retry 3 https://github.com/nushell/nushell/releases/download/0.116.1/nu-0.116.1-x86_64-unknown-linux-musl.tar.gz -o /tmp/nu.tar.gz \
    && echo '13ef75df08df30f8d7b031df538e82a52c6e74ce839b1a9091c3a3f1969c3742  /tmp/nu.tar.gz' | sha256sum -c - \
    && tar -xzf /tmp/nu.tar.gz -C /tmp \
    && install /tmp/nu-0.116.1-x86_64-unknown-linux-musl/nu /usr/local/bin/nu \
    && rm -rf /tmp/nu*
RUN curl -fsSL --retry 3 https://api.github.com/repos/darlinghq/darling/releases/tags/v0.1.20260608 -o /tmp/release.json \
    && url="$(jq -er '[.assets[] | select(.name | test("^debs_.*\\.zip$")) | .browser_download_url] | if length == 1 then .[0] else error("expected one debs asset") end' /tmp/release.json)" \
    && curl -fsSL --retry 3 "$url" -o /tmp/debs.zip \
    && echo '27469ef3932da2e91dd7fb34b70e3628a3e54b7af9fb5480051f44af35eca1fd  /tmp/debs.zip' | sha256sum -c - \
    && mkdir /tmp/debs && unzip -q /tmp/debs.zip -d /tmp/debs \
    && apt-get update && find /tmp/debs -name '*.deb' -print0 | xargs -0 apt-get install -y \
    && darling --version \
    && rm -rf /tmp/debs /tmp/debs.zip /tmp/release.json /var/lib/apt/lists/*
WORKDIR /workspace
