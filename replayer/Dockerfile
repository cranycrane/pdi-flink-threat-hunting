FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2
COPY *.py /app/
# The script runs as the host user, so everyone must be able to read it.
RUN chmod -R a+rX /app
ENTRYPOINT ["python", "/app/replay.py"]
