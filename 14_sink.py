"""Сервис 3 - Приёмник: читает answers (группа iceberg-sink) и дописывает ответы в таблицу Iceberg.

Колонки таблицы совпадают с полями сообщения. Offset фиксируется только после успешной записи в Iceberg.
Повтор одного vacancy_id (например, сервис модели ответил дважды после аварийной остановки) в таблицу
не попадает: идентификаторы, уже лежащие в таблице, пропускаются.
"""
import argparse
import json
import signal
import time

import pyarrow as pa
from confluent_kafka import Consumer
from pyiceberg.io.pyarrow import schema_to_pyarrow
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from config import get_catalog
from kconf import ANSWERS_TABLE, BOOTSTRAP, GROUP_SINK, TOPIC_ANS, log, validator

ap = argparse.ArgumentParser()
ap.add_argument('--batch', type=int, default=10, help='сколько ответов копить перед записью')
ap.add_argument('--wait', type=float, default=3.0, help='но не дольше стольких секунд')
a = ap.parse_args()

SCHEMA = Schema(NestedField(1, 'vacancy_id', LongType(), required=False),
                NestedField(2, 'grade', StringType(), required=False),
                NestedField(3, 'work_format', StringType(), required=False),
                NestedField(4, 'model', StringType(), required=False),
                NestedField(5, 'answered_at', StringType(), required=False))
cat = get_catalog()
cat.create_namespace_if_not_exists('lakehouse')
table = cat.create_table_if_not_exists(ANSWERS_TABLE, schema=SCHEMA)       # тот же каталог, что и таблицы ДЗ 6
pa_schema = schema_to_pyarrow(table.schema())
seen = set(table.scan(selected_fields=('vacancy_id',)).to_arrow()['vacancy_id'].to_pylist())
log(f'sink started: group={GROUP_SINK}, таблица {ANSWERS_TABLE}, уже в таблице {len(seen)} ответов')

check = validator('answer')
c = Consumer({'bootstrap.servers': BOOTSTRAP, 'group.id': GROUP_SINK, 'enable.auto.commit': False,
              'auto.offset.reset': 'earliest'})
c.subscribe([TOPIC_ANS])
running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)
buf, last, t_first, dups_total, written = [], None, None, 0, 0
while running:
    m = c.poll(0.5)
    if m is not None and not m.error():
        ans = json.loads(m.value().decode('utf-8'))
        check.validate(ans)
        buf.append(ans)
        last = m
        t_first = t_first or time.time()
    if buf and (len(buf) >= a.batch or time.time() - t_first >= a.wait):
        new, dups = [], 0
        for r in buf:
            if r['vacancy_id'] in seen:
                dups += 1
                log(f'повтор vacancy_id={r["vacancy_id"]} пропущен')
            else:
                seen.add(r['vacancy_id'])
                new.append(r)
        if new:
            cols = {k: [r[k] for r in new] for k in pa_schema.names}
            table.append(pa.table(cols, schema=pa_schema))
            written += len(new)
        c.commit(message=last, asynchronous=False)             # offset - только после записи в Iceberg
        dups_total += dups
        log(f'записано в Iceberg {len(new)} (пропущено повторов {dups}); всего записано {written}, offset={last.offset()}')
        buf, last, t_first = [], None, None
c.close()
log(f'sink stopped: записано {written}, повторов пропущено {dups_total}')
