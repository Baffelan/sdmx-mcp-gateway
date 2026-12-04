FROM python:3.12-slim

WORKDIR /app

# Install uv
RUN pip install --no-cache-dir uv

# Copy dependency files first (for layer caching)
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev

# Copy application code
COPY . .

EXPOSE 8000

# Stateless: the gateway keeps no per-session state, and without session IDs a redeploy
# cannot strand a client mid-handshake with "Session not found" (HTTP 404).
# exec: uv replaces the shell as PID 1, so the platform's SIGTERM reaches uvicorn and
# in-flight requests finish instead of being killed at the stop timeout.
CMD ["sh", "-c", "exec uv run python main_server.py --transport streamable-http --stateless --host ${HOST:-0.0.0.0} --port ${PORT:-8000}"]
