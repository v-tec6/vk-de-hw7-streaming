"""Этап 5. Проверка таблицы ответов: потери, дубли, выгрузка в файл, скорость обработки."""
import csv
import json
import os
from collections import Counter
from datetime import datetime

from confluent_kafka import Consumer, TopicPartition

from config import get_catalog
from kconf import ANSWERS_TABLE, BATCH_FILE, BOOTSTRAP, GROUP_DECISION, GROUP_SINK, TOPIC_ANS, TOPIC_VAC

sent_ids = [json.loads(l)['vacancy_id'] for l in open(BATCH_FILE, encoding='utf-8')]
t = get_catalog().load_table(ANSWERS_TABLE)
rows = t.scan().to_arrow().to_pylist()
ids = [r['vacancy_id'] for r in rows]
cnt = Counter(ids)
dups = {k: v for k, v in cnt.items() if v > 1}
missing = sorted(set(sent_ids) - set(ids))
extra = sorted(set(ids) - set(sent_ids))
print(f'отправлено вакансий: {len(sent_ids)} (уникальных {len(set(sent_ids))})')
print(f'строк в таблице {ANSWERS_TABLE}: {len(rows)}; уникальных vacancy_id: {len(cnt)}')
print(f'потеряно: {len(missing)} {missing[:10]}; лишних: {len(extra)}; задвоено: {len(dups)} {dict(list(dups.items())[:10])}')
print('снапшоты таблицы:', len(t.snapshots()))

c = Consumer({'bootstrap.servers': BOOTSTRAP, 'group.id': 'verify-tmp'})
for topic in (TOPIC_VAC, TOPIC_ANS):
    lo, hi = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    print(f'топик {topic}: сообщений в Kafka {hi - lo} (offset {lo}..{hi})')
for g in (GROUP_DECISION, GROUP_SINK):
    topic = TOPIC_VAC if g == GROUP_DECISION else TOPIC_ANS
    cg = Consumer({'bootstrap.servers': BOOTSTRAP, 'group.id': g, 'enable.auto.commit': False})
    off = cg.committed([TopicPartition(topic, 0)], timeout=10)[0].offset
    cg.close()
    hi = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)[1]
    print(f'группа {g}: зафиксирован offset {off} из {hi}, лаг {hi - off}')
c.close()

print('\nгрейды:', dict(sorted(Counter(r['grade'] for r in rows).items())))
print('формат:', dict(sorted(Counter(r['work_format'] for r in rows).items())))
print('модель:', dict(Counter(r['model'] for r in rows)))

ts = sorted(datetime.fromisoformat(r['answered_at']) for r in rows)
span = (ts[-1] - ts[0]).total_seconds()
print(f'\nпервый ответ {ts[0].isoformat()}, последний {ts[-1].isoformat()}; интервал {span:.0f} с')
print(f'средняя скорость: {(len(ts) - 1) / span * 60:.1f} вакансий/мин (по answered_at)')
per_min = Counter(x.strftime('%H:%M') for x in ts)
print('ответов по минутам:', dict(sorted(per_min.items())))
gaps = [(ts[i + 1] - ts[i]).total_seconds() for i in range(len(ts) - 1)]
big = [(ts[i].strftime('%H:%M:%S'), round(g)) for i, g in enumerate(gaps) if g > 20]
print('паузы между ответами дольше 20 с (время, секунд):', big)

os.makedirs('export', exist_ok=True)
rows.sort(key=lambda r: r['answered_at'])
with open('export/answers.csv', 'w', newline='', encoding='utf-8') as f:
    w = csv.DictWriter(f, fieldnames=['vacancy_id', 'grade', 'work_format', 'model', 'answered_at'])
    w.writeheader()
    w.writerows(rows)
print(f'\nвыгружено {len(rows)} строк -> export/answers.csv')
