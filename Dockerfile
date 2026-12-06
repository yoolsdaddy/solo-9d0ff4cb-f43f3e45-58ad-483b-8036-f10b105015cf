FROM python:3.11-slim

# 演练环境变量：共享卷挂载点（与 docker-compose.yml 的命名卷对应）
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    SHARED_VOLUME_DIR=/data/shared \
    RECEIPT_DIR=/data/receipts \
    HOST=0.0.0.0 \
    PORT=8000

WORKDIR /app

# 先装依赖，利用层缓存
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# 拷贝应用与看板
COPY app ./app
COPY static ./static

# 非 root 运行；命名卷首次挂载时会继承该目录属主
RUN useradd --create-home --uid 10001 drill \
    && mkdir -p /data/shared /data/receipts \
    && chown -R drill:drill /data/shared /data/receipts /app
USER drill

VOLUME ["/data/shared", "/data/receipts"]
EXPOSE 8000

HEALTHCHECK --interval=5s --timeout=3s --start-period=4s --retries=12 \
    CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8000/healthz', timeout=3).status==200 else 1)"

CMD ["sh", "-c", "uvicorn app.main:app --host ${HOST:-0.0.0.0} --port ${PORT:-8000}"]
