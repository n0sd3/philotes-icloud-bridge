# Imagem do bridge em dois estágios, a partir do código: não precisa de nada compilado antes.
#
#   docker build -f docker/Dockerfile -t skykeep-bridge:local .
#   docker build -f docker/Dockerfile --build-arg RUN_TESTS=1 -t skykeep-bridge:local .
#
# A compilação baixa as dependências (crates.io e as crates quince-* do GitHub, no commit preso
# no Cargo.lock): precisa de rede. `--locked` recusa um Cargo.lock que não bata com o Cargo.toml.

# 1) compilação: o Rust do rust-toolchain.toml. libdbus-1-dev + pkg-config: o crate keyring
#    (dependência do motor) liga a libdbus no binário mesmo usando o armazenamento em arquivo.
FROM rust:1.98.1-bookworm AS build
RUN apt-get update -qq \
 && apt-get install -y -qq --no-install-recommends libdbus-1-dev pkg-config \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY rust-toolchain.toml Cargo.toml Cargo.lock ./
COPY src ./src
# RUN_TESTS=1 roda a suíte (`cargo test`) antes de compilar; um teste que falha para a imagem.
ARG RUN_TESTS=0
# BUILD_JOBS limita os processos paralelos do cargo (0 = o padrão do cargo, um por CPU).
ARG BUILD_JOBS=0
RUN if [ "$BUILD_JOBS" != "0" ]; then export CARGO_BUILD_JOBS="$BUILD_JOBS"; fi \
 && if [ "$RUN_TESTS" = "1" ]; then cargo test --release --locked; fi \
 && cargo build --release --locked \
 && cp target/release/skykeep-bridge /skykeep-bridge

# 2) execução: só o binário sobre um Debian enxuto (sem o registro do cargo nem o target).
# libdbus: ver acima. ca-certificates: o rustls-platform-verifier confia nas raízes do sistema.
FROM debian:bookworm-slim
RUN apt-get update -qq \
 && apt-get install -y -qq --no-install-recommends libdbus-1-3 ca-certificates \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10002 --home-dir /state --shell /usr/sbin/nologin bridge \
 && mkdir -p /state && chown 10002:10002 /state && chmod 700 /state
# /state já existe com o dono certo: um volume nomeado montado ali herda o dono e o modo.
COPY --from=build /skykeep-bridge /usr/local/bin/skykeep-bridge
USER 10002:10002
ENV BRIDGE_STATE=/state BRIDGE_LISTEN=0.0.0.0:8080
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/skykeep-bridge"]
CMD ["serve"]
