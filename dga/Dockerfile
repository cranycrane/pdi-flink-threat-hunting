FROM python:3.12-slim
# tldextract obsahuje i seznam doménových koncovek, proto pevná verze.
RUN pip install --no-cache-dir scikit-learn==1.10.0 tldextract==5.4.0
COPY scorer.py train.py /app/
# Skript běží pod uživatelem hostitele, musí ho proto smět číst každý.
RUN chmod -R a+rX /app
ENTRYPOINT ["python", "/app/train.py"]
