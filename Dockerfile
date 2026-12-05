FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 QUEUEBOX_DB=/data/queue.sqlite
COPY queuebox.py .
RUN mkdir /data && chown 10001:10001 /data
USER 10001:10001
VOLUME ["/data"]
ENTRYPOINT ["python", "/app/queuebox.py"]
CMD ["worker"]
