FROM node:20-slim

ARG RESIN_DOWNLOAD_URL=https://img.1024.loc.cc/resin
ARG CACHE_BUST=1
WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl tar \
    && rm -rf /var/lib/apt/lists/*

# 构建阶段拉取自定义 resin 并校验 Linux ELF 文件头 (7f454c46)
RUN echo ">>> 构建批次: $CACHE_BUST，正在下载: $RESIN_DOWNLOAD_URL" && \
    curl -fSL -A "Mozilla/5.0" --retry 3 --retry-delay 2 -o /app/resin "$RESIN_DOWNLOAD_URL" && \
    MAGIC="$(head -c 4 /app/resin | od -An -tx1 | tr -d ' \n')" && \
    if [ "$MAGIC" != "7f454c46" ]; then \
      echo ">>> 错误：下载到的不是 Linux ELF 可执行文件 (文件头: $MAGIC)，开头内容："; \
      head -c 200 /app/resin; echo ""; \
      exit 1; \
    fi && \
    chmod +x /app/resin

COPY package.json index.js ./
RUN mkdir -p /app/data/state /app/data/cache /app/data/log

CMD ["node", "index.js"]
