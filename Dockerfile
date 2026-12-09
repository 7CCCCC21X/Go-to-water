# prematch-mm 容器镜像。Railway 会自动用仓库根目录的这个 Dockerfile 构建。
# 运行时的配置和密钥全部来自环境变量 / 卷，镜像里不含任何真实配置。见 README「部署到 Railway」。

# ---- 构建 ----
FROM rust:1.97-slim-trixie AS build
WORKDIR /src

# 先只编译依赖：Cargo.toml / Cargo.lock 不变时这一层走缓存，改代码只重编本项目
COPY Cargo.toml Cargo.lock ./
RUN mkdir src \
 && echo 'fn main() {}' > src/main.rs \
 && touch src/lib.rs \
 && cargo build --release --locked \
 && rm -rf src

COPY src ./src
# touch：COPY 保留的修改时间可能比上一层的空文件还旧，不 touch 的话 cargo 会以为不用重编
RUN touch src/main.rs src/lib.rs \
 && cargo build --release --locked

# ---- 运行 ----
FROM debian:trixie-slim
# 根证书直接从构建镜像拷（同一个 Debian 版本装好的 ca-certificates），运行阶段不用 apt-get、不用联网
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /src/target/release/prematch-mm /usr/local/bin/prematch-mm

WORKDIR /app
# 示例配置，方便在容器里 `prematch-mm check --config config/example.toml`
COPY config/example.toml config/odds.example.toml ./config/

# 默认输出 Railway 能解析的 JSON 日志（level / message + 字段）。
# 看板在容器里监听所有地址（容器外只能通过映射 / 平台转发的端口访问）；不在容器里运行时默认只监听本机
ENV LOG_FORMAT=json \
    RUST_LOG=info \
    DASHBOARD_BIND=0.0.0.0

# 以 root 运行：Railway 的卷以 root 挂载，非 root 用户写不进 /data（状态文件 state.json、解除熔断请求都写在那里）。
# exec 形式启动：程序就是 PID 1，能直接收到平台停机时发的 SIGTERM，全撤后退出。
CMD ["prematch-mm", "run"]
