FROM python:3-alpine

RUN pip install --no-cache-dir pika docker

WORKDIR /app

COPY common ./common/
COPY services/join_average .

ENTRYPOINT ["python3", "main.py"]