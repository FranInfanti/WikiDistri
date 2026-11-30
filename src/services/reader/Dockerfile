FROM python:3-alpine

RUN pip install --no-cache-dir pika docker nltk && \
    python -c "import nltk; nltk.download('stopwords')"

WORKDIR /app

COPY common ./common/
COPY services/reader .

ENTRYPOINT ["python3", "main.py"]