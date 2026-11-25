FROM rust:1.90.0-bookworm AS build
WORKDIR /work/rangecairn
COPY . .
RUN cargo build --release --locked --offline

FROM python:3.12.8-slim-bookworm AS verify
WORKDIR /work/rangecairn
COPY --from=build /work/rangecairn/target/release/rangecairn /usr/local/bin/rangecairn
COPY fixtures fixtures
COPY scripts scripts
CMD ["python3", "scripts/blackbox.py", "--bin", "/usr/local/bin/rangecairn", "--work", "/work/rangecairn/var"]

FROM build AS engine
ENTRYPOINT ["/work/rangecairn/target/release/rangecairn"]
