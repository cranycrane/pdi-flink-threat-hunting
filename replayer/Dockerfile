FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2
COPY replay.py /app/replay.py
ENTRYPOINT ["python", "/app/replay.py"]
