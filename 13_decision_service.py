"""Сервис 2 - Decision Service: читает vacancies, определяет грейд и формат работы, пишет в answers.

Читает топик в составе группы decision-service. Автоматическая фиксация offset выключена: offset
фиксируется только после того, как ответ отправлен в топик answers и доставка подтверждена. Если сервис
убит посреди работы, после запуска он продолжает с последнего зафиксированного offset.
Пауза на каждую вакансию (--pause, по умолчанию 1,5 с) добавлена намеренно: сервис на правилах отвечает
за миллисекунды, а без паузы нельзя замерить лаг и сделать тест на остановку.
"""
import argparse
import json
import signal
import time

from confluent_kafka import Consumer, Producer

from kconf import BOOTSTRAP, GROUP_DECISION, MODEL_NAME, TOPIC_ANS, TOPIC_VAC, log, now_iso, validator
from rules import classify

ap = argparse.ArgumentParser()
ap.add_argument('--pause', type=float, default=1.5, help='искусственная пауза на вакансию, с')
a = ap.parse_args()

check_in, check_out = validator('vacancy'), validator('answer')
c = Consumer({'bootstrap.servers': BOOTSTRAP, 'group.id': GROUP_DECISION, 'enable.auto.commit': False,
              'auto.offset.reset': 'earliest'})
p = Producer({'bootstrap.servers': BOOTSTRAP, 'acks': 'all', 'enable.idempotence': True})
c.subscribe([TOPIC_VAC])
running = True


def stop(*_):
    global running
    running = False


signal.signal(signal.SIGTERM, stop)
signal.signal(signal.SIGINT, stop)
log(f'decision service started: group={GROUP_DECISION}, pause={a.pause} s, model={MODEL_NAME}')
done, t0 = 0, time.time()
while running:
    m = c.poll(1.0)
    if m is None:
        continue
    if m.error():
        log(f'ошибка consumer: {m.error()}')
        continue
    v = json.loads(m.value().decode('utf-8'))
    check_in.validate(v)
    grade, fmt = classify(v['name'], v['description'])
    time.sleep(a.pause)                                       # искусственная пауза (см. описание вверху)
    ans = {'vacancy_id': v['vacancy_id'], 'grade': grade, 'work_format': fmt, 'model': MODEL_NAME,
           'answered_at': now_iso()}
    check_out.validate(ans)
    p.produce(TOPIC_ANS, key=str(v['vacancy_id']), value=json.dumps(ans, ensure_ascii=False).encode('utf-8'))
    p.flush()                                                 # ответ доставлен в Kafka ...
    c.commit(message=m, asynchronous=False)                   # ... и только теперь фиксируем offset
    done += 1
    log(f'offset={m.offset()} vacancy_id={v["vacancy_id"]} grade={grade} work_format={fmt} '
        f'(обработано в этом запуске: {done}, {done / (time.time() - t0) * 60:.1f} вак./мин)')
c.close()
log('decision service stopped')
