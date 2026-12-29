FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.16.2
COPY replay.py compare.py /app/
# Skript běží pod uživatelem hostitele, musí ho proto smět číst každý.
RUN chmod -R a+rX /app
ENTRYPOINT ["python", "/app/replay.py"]
