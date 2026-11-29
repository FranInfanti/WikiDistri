FROM python:3-alpine

RUN pip install --no-cache-dir pika requests docker

WORKDIR /app

COPY common ./common/
COPY services/downloader .

ENTRYPOINT ["python3", "main.py"]