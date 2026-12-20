"""Этап 1. Подготовка батча: вакансии из слоя silver (ДЗ 6), от новых к старым, без повторов описания.

Правила: сортировка по published_at (новые первыми), при равной дате по vacancy_id по убыванию;
из вакансий с абсолютно одинаковым description остаётся первая; берём первые N (по умолчанию 150).
В silver нет текста описания, поэтому он берётся из bronze по vacancy_id (там лежит исходный CSV).
"""
import argparse
import json
import statistics

import pyarrow as pa
from pyiceberg.expressions import In

from config import BRONZE, SILVER, get_catalog
from kconf import BATCH_FILE, log

ap = argparse.ArgumentParser()
ap.add_argument('--n', type=int, default=150)
a = ap.parse_args()

cat = get_catalog()
s = cat.load_table(SILVER).scan(selected_fields=('vacancy_id', 'name', 'published_at')).to_arrow().to_pandas()
log(f'silver: {len(s)} вакансий')
s = s.sort_values(['published_at', 'vacancy_id'], ascending=[False, False]).reset_index(drop=True)

ids = [str(i) for i in s['vacancy_id']]
d = cat.load_table(BRONZE).scan(row_filter=In('vacancy_id', ids),
                               selected_fields=('vacancy_id', 'description')).to_arrow().to_pandas()
d['vacancy_id'] = d['vacancy_id'].astype('int64')
s = s.merge(d, on='vacancy_id', how='left')
assert s['description'].notna().all(), 'нет описания у части вакансий'
log(f'описания получены из bronze: {len(d)} строк')

before = len(s)
s = s.drop_duplicates(subset='description', keep='first').reset_index(drop=True)   # keep='first' - первая в порядке сортировки
log(f'дедупликация по description: {before} -> {len(s)} (убрано {before - len(s)})')
batch = s.head(a.n)
assert len(batch) >= a.n, 'после дедупликации вакансий меньше нужного'

with open(BATCH_FILE, 'w', encoding='utf-8') as f:
    for r in batch.itertuples():
        f.write(json.dumps({'vacancy_id': int(r.vacancy_id), 'name': r.name, 'description': r.description},
                           ensure_ascii=False) + '\n')
lens = [len(x) for x in batch['description']]
log(f'в батче {len(batch)} вакансий -> {BATCH_FILE}')
log(f'published_at в батче: от {batch["published_at"].min()} до {batch["published_at"].max()}')
log(f'vacancy_id: от {batch["vacancy_id"].min()} до {batch["vacancy_id"].max()}; '
    f'длина описания, символов: min {min(lens)}, медиана {int(statistics.median(lens))}, max {max(lens)}')
print('первые 5:'); print(batch[['vacancy_id', 'published_at', 'name']].head(5).to_string(index=False))
print('последние 3:'); print(batch[['vacancy_id', 'published_at', 'name']].tail(3).to_string(index=False))
