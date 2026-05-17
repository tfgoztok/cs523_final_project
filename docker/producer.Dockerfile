FROM python:3.11-slim

WORKDIR /app

COPY producer/requirements.txt /app/producer/requirements.txt
RUN pip install --no-cache-dir -r /app/producer/requirements.txt

COPY producer /app/producer

CMD ["python", "-m", "producer.wikimedia_producer"]
