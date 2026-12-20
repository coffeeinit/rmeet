FROM rust:1-slim AS build
WORKDIR /app
COPY . .
RUN cargo build --release --bin meet-server
FROM debian:bookworm-slim
# coturn included so the single container auto-launches TURN relay
RUN apt-get update && apt-get install -y --no-install-recommends coturn ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /app/target/release/meet-server .
COPY frontend/dist frontend/dist
ENV PORT=3000 UDP_PORT=40000
EXPOSE 3000/tcp 40000-40007/udp 3478/tcp 3478/udp 49152-49200/udp
# non-root: all ports above are >1024
USER nobody
HEALTHCHECK --interval=30s --timeout=3s \
  CMD bash -c 'exec 3<>/dev/tcp/127.0.0.1/3000 && printf "GET /health HTTP/1.0\r\n\r\n" >&3 && grep -q ok <&3'
CMD ["./meet-server"]
