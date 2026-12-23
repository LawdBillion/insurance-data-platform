FROM python:3.12-slim
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
COPY sql ./sql
RUN pip install --no-cache-dir -e .
ENV INS_DATA_DIR=/data
VOLUME /data
ENTRYPOINT ["ins"]
CMD ["--help"]
