"""Общие настройки ДЗ 7: Kafka, топики, группы потребителей, схемы сообщений."""
import json
import os
from datetime import datetime, timezone

import jsonschema

BOOTSTRAP = os.environ.get('KAFKA_BOOTSTRAP', 'kafka:9092')
TOPIC_VAC = 'vacancies'
TOPIC_ANS = 'answers'
GROUP_DECISION = 'decision-service'      # группа сервиса модели
GROUP_SINK = 'iceberg-sink'              # группа приёмника
ANSWERS_TABLE = 'lakehouse.vacancy_answers'
BATCH_FILE = os.environ.get('BATCH_FILE', 'data/vacancies_batch.jsonl')
SCHEMA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'schemas')
MODEL_NAME = 'regex-rules-v1'

GRADES = ['junior', 'middle', 'senior', 'lead', 'unknown']
FORMATS = ['офис', 'гибрид', 'удалённо', 'не указано']


def now_iso():
    """Время в ISO 8601, UTC, с миллисекундами: 2026-12-20T19:05:00.123"""
    return datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%S.%f')[:-3]


def validator(name):
    with open(os.path.join(SCHEMA_DIR, f'{name}.schema.json'), encoding='utf-8') as f:
        return jsonschema.Draft202012Validator(json.load(f))


def log(msg):
    print(f'{now_iso()} {msg}', flush=True)
