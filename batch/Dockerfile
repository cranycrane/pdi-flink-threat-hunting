FROM python:3.12-slim
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyspark==4.0.1 tldextract==5.4.0
COPY dga/scorer.py dga/model.json /app/dga/
COPY batch/batch.py /app/
ENTRYPOINT ["python", "/app/batch.py"]
