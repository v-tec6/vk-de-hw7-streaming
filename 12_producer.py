"""Сервис 1 - Отправитель: по одной отправляет вакансии из батча в топик vacancies."""
import argparse
import json
import time

from confluent_kafka import Producer

from kconf import BATCH_FILE, BOOTSTRAP, TOPIC_VAC, log, now_iso, validator

ap = argparse.ArgumentParser()
ap.add_argument('--delay', type=float, default=0.2, help='пауза между вакансиями, с')
a = ap.parse_args()

check = validator('vacancy')
p = Producer({'bootstrap.servers': BOOTSTRAP, 'acks': 'all', 'enable.idempotence': True})
sent, errors = 0, []


def on_delivery(err, msg):
    if err:
        errors.append(str(err))


with open(BATCH_FILE, encoding='utf-8') as f:
    for line in f:
        v = json.loads(line)
        v['sent_at'] = now_iso()
        check.validate(v)                              # сообщение соответствует схеме
        p.produce(TOPIC_VAC, key=str(v['vacancy_id']), value=json.dumps(v, ensure_ascii=False).encode('utf-8'),
                  on_delivery=on_delivery)
        p.poll(0)
        sent += 1
        if sent % 25 == 0:
            log(f'отправлено {sent}')
        time.sleep(a.delay)
p.flush()
log(f'producer done: отправлено {sent}, ошибок доставки {len(errors)}')
