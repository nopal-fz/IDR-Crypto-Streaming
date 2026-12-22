FROM python:3.13-slim

COPY --from=ghcr.io/astral-sh/uv:0.11 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy PYTHONUNBUFFERED=1

WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY src ./src
COPY schemas ./schemas
RUN uv sync --frozen --no-dev

ENV TRADE_SCHEMA_PATH=/app/schemas/trade.avsc PATH="/app/.venv/bin:$PATH"
# the state volume inherits this ownership on first mount
RUN mkdir /data && chown nobody /data
USER nobody
CMD ["collector"]
