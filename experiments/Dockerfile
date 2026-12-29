FROM python:3.12-slim
RUN pip install --no-cache-dir matplotlib==3.10.8
COPY plot.py /app/plot.py
RUN chmod -R a+rX /app
ENTRYPOINT ["python", "/app/plot.py"]
