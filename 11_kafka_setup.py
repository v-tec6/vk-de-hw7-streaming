"""Этап 2. Создание двух топиков Kafka (vacancies, answers). --recreate удаляет их и создаёт заново."""
import argparse
import time

from confluent_kafka.admin import AdminClient, NewTopic

from kconf import BOOTSTRAP, GROUP_DECISION, GROUP_SINK, TOPIC_ANS, TOPIC_VAC, log

ap = argparse.ArgumentParser()
ap.add_argument('--recreate', action='store_true')
a = ap.parse_args()

adm = AdminClient({'bootstrap.servers': BOOTSTRAP})
existing = set(adm.list_topics(timeout=20).topics)
if a.recreate:
    for f in adm.delete_consumer_groups([GROUP_DECISION, GROUP_SINK]).values():
        try:
            f.result()
        except Exception as e:                      # группы может не быть
            log(f'группа не удалена: {e}')
    for t, f in adm.delete_topics([t for t in (TOPIC_VAC, TOPIC_ANS) if t in existing]).items():
        f.result()
        log(f'топик {t} удалён')
    time.sleep(3)
    existing = set(adm.list_topics(timeout=20).topics)

for t, f in adm.create_topics([NewTopic(t, num_partitions=1, replication_factor=1)
                               for t in (TOPIC_VAC, TOPIC_ANS) if t not in existing]).items():
    f.result()
    log(f'топик {t} создан')
md = adm.list_topics(timeout=20)
for t in (TOPIC_VAC, TOPIC_ANS):
    print(f'topic {t}: partitions = {len(md.topics[t].partitions)}')
