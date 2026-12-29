FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY config ./config
RUN pip install --no-cache-dir .
ENV LLM_GATEWAY_CONFIG=/app/config/gateway.example.toml
EXPOSE 8101
CMD ["uvicorn", "llm_gateway.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8101"]
