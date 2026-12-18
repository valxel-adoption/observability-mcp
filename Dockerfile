FROM python:3.15-slim
WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install --no-cache-dir ".[postgres,service,telemetry]" && useradd --uid 10001 --no-create-home obs
USER 10001
# Mount the domain's config (and its data contracts) at /config; secrets come from the environment.
ENTRYPOINT ["valxel-obs"]
CMD ["mcp", "--config", "/config/obs.yaml"]
