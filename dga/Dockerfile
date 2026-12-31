FROM python:3.12-slim
# tldextract also contains the list of domain suffixes, hence the pinned version.
RUN pip install --no-cache-dir scikit-learn==1.10.0 tldextract==5.4.0
COPY scorer.py train.py /app/
# The script runs as the host user, so everyone must be able to read it.
RUN chmod -R a+rX /app
ENTRYPOINT ["python", "/app/train.py"]
