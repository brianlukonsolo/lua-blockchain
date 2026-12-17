FROM openresty/openresty:1.31.9.1-2-bookworm

LABEL version="9.0.0" \
      maintainer="Brian M Lukonsolo" \
      project="lua-blockchain"

# lua-socket/lua-sec: HTTP and native peer transport, lua-luaossl: SHA-256,
# lua-sql-sqlite3: chain storage, openssl: wallet keys and signatures
RUN apt-get update && \
    apt-get install -y --no-install-recommends lua-socket lua-sec lua-cjson lua-sql-sqlite3 lua-luaossl ca-certificates luajit openssl && \
    rm -rf /var/lib/apt/lists/*

RUN mkdir -p /app/data /tests

COPY app/ /app/
COPY tests/ /tests/

RUN chmod +x /app/entrypoint.sh

EXPOSE 8080 19100 19090/udp

ENTRYPOINT ["/app/entrypoint.sh"]

CMD ["openresty", "-p", "/app/", "-c", "/app/nginx.conf"]
