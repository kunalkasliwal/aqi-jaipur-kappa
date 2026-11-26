FROM python:3.11-slim-bookworm

WORKDIR /app

COPY producer/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

COPY jobs/common_aqi.py /app/common_aqi.py
COPY producer/producer.py /app/producer.py

ENV PYTHONUNBUFFERED=1

CMD ["python", "/app/producer.py"]
