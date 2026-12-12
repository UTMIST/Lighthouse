FROM node:24.22.1-bookworm-slim AS upstream
WORKDIR /srv/gateway
COPY --chmod=0644 package*.json ./
RUN npm ci --omit=dev --ignore-scripts --no-audit --no-fund
COPY context context
RUN chmod -R a+rX context
ENV INFLUX_DB_INSTANCE_URL=http://mcp-read-private:8182 \
    INFLUX_DB_PRODUCT_TYPE=core INFLUX_MCP_TOOL_PROFILE=readonly \
    INFLUX_DB_TOKEN=read-proxy MCP_LOG_TOOL_CALLS=false
USER node
CMD ["/srv/gateway/node_modules/.bin/influxdb-mcp-server"]

FROM python:3.14-slim-bookworm AS http
WORKDIR /srv/gateway
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt
COPY --chmod=0644 read_proxy.py access.py email_auth.py ./
COPY --from=upstream /usr/local/bin/node /usr/local/bin/node
COPY --from=upstream /srv/gateway /srv/gateway
ENV PYTHONDONTWRITEBYTECODE=1 FASTMCP_HOME=/tmp/fastmcp
USER 65532:65532
CMD ["python", "access.py"]
