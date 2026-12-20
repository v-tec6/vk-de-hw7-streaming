# Образ hw3 (Python 3.12) + PyIceberg (как в ДЗ 6) + клиент Kafka
FROM hw3
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt
WORKDIR /app
