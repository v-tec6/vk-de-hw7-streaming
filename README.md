# ДЗ 7. Потоковая обработка вакансий: Kafka -> сервис решений -> Iceberg

Студент: Степанов Виктор Михайлович, ИСУ 467592. Вариант 3 «Программист, разработчик на Java».

Конвейер: Отправитель -> Kafka (топик `vacancies`) -> Сервис решений (правила на регулярных выражениях, пауза 1,5 с на вакансию) -> Kafka (топик `answers`) -> Запись в Iceberg (`lakehouse.vacancy_answers`, тот же каталог, что в ДЗ 6).

Отчёт: [hw7.pdf](hw7.pdf).

## Состав

- `schemas/vacancy.schema.json`, `schemas/answer.schema.json` - схемы сообщений;
- `10_prepare_batch.py` - батч из silver (150 вакансий, сортировка, дедупликация по описанию);
- `11_kafka_setup.py` - создание топиков; `12_producer.py` - отправитель; `13_decision_service.py` + `rules.py` - сервис решений; `14_sink.py` - запись в Iceberg; `15_verify.py` - проверка целостности и выгрузка;
- `lag_watch.sh` - периодическая запись лага `kafka-consumer-groups.sh`;
- `data/vacancies_batch.jsonl` - батч; `out/` - журналы запусков; `export/answers.csv` - таблица ответов.
