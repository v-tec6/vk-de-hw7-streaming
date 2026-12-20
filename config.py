"""Общие настройки ДЗ 6: S3 (RustFS), каталог Iceberg на SQLite, Spark, описание таблиц."""
import os
import re

import boto3
from botocore.config import Config
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.transforms import MonthTransform
from pyiceberg.types import (BooleanType, DateType, DoubleType, IntegerType, ListType, LongType,
                             NestedField, StringType)

# ---------- S3 (RustFS из ДЗ 3) ----------
S3_ENDPOINT = os.environ.get('S3_ENDPOINT', 'http://rustfs:9000')
S3_ACCESS_KEY = os.environ.get('S3_ACCESS_KEY', 'rustfsadmin')
S3_SECRET_KEY = os.environ.get('S3_SECRET_KEY', 'rustfsadmin')
RAW_BUCKET = os.environ.get('BUCKET', 'hh-lake')                  # исходный CSV и результаты ДЗ 3
RAW_KEY = os.environ.get('RAW_KEY', 'raw/it_vacancies_2024.csv')
LAKE_BUCKET = os.environ.get('LAKE_BUCKET', 'lakehouse')          # новый бакет: хранилище таблиц Iceberg
WAREHOUSE = f's3://{LAKE_BUCKET}/warehouse'
CATALOG_DB = os.environ.get('CATALOG_DB', '/app/catalog/catalog.db')   # каталог - файл SQLite

NAMESPACE = 'lakehouse'
BRONZE = f'{NAMESPACE}.bronze_vacancies'
SILVER = f'{NAMESPACE}.silver_java_vacancies'
GOLD = f'{NAMESPACE}.gold_skill_stacks'
TAG_HW3 = 'hw3'

# ---------- Вариант 3 (как в ДЗ 3) ----------
ROLE = 'Программист, разработчик'
JAVA_RE_TEXT = r'(^|[^a-zа-яё])java([^a-zа-яё]|$)'     # слово Java в названии
JAVA_SCRIPT_RE_TEXT = r'java +script'                  # но не JavaScript
KEY_SEP = ' | '
MIN_NET, MAX_NET = 10_000, 2_000_000
NET_FACTOR = 0.87                                      # gross -> «на руки»

COLUMNS = ['source', 'vacancy_id', 'status', 'snapshot_date', 'published_at', 'area',
           'employer_id', 'employer_inn', 'employer_ogrn', 'employer_name', 'name', 'role',
           'sphere', 'salary_from', 'salary_to', 'currency', 'gross', 'experience', 'schedule',
           'employment', 'key_skills', 'description', 'url']


def s3_client():
    return boto3.client(
        's3', endpoint_url=S3_ENDPOINT, aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY, region_name='us-east-1',
        config=Config(s3={'addressing_style': 'path'}, retries={'max_attempts': 5}))


def get_catalog():
    """Каталог Iceberg: метаданные таблиц лежат в SQLite-файле, данные и metadata.json - в S3."""
    os.makedirs(os.path.dirname(CATALOG_DB), exist_ok=True)
    return SqlCatalog(
        'hw6', uri=f'sqlite:///{CATALOG_DB}', warehouse=WAREHOUSE,
        **{'s3.endpoint': S3_ENDPOINT, 's3.access-key-id': S3_ACCESS_KEY,
           's3.secret-access-key': S3_SECRET_KEY, 's3.region': 'us-east-1',
           's3.force-virtual-addressing': 'false'})


def get_spark():
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.master('local[*]').appName('hw6')
             .config('spark.driver.memory', os.environ.get('SPARK_MEM', '3g'))
             .config('spark.driver.host', '127.0.0.1')
             .config('spark.driver.bindAddress', '127.0.0.1')
             .config('spark.ui.enabled', 'false')
             .config('spark.ui.showConsoleProgress', 'false')
             .config('spark.sql.shuffle.partitions', '8')
             .config('spark.sql.session.timeZone', 'UTC')
             .getOrCreate())
    spark.sparkContext.setLogLevel('ERROR')
    return spark


# ---------- Схемы таблиц ----------
def bronze_schema():
    return Schema(*[NestedField(i + 1, c, StringType(), required=False) for i, c in enumerate(COLUMNS)])


def silver_schema():
    f = [
        ('vacancy_id', LongType()), ('published_at', DateType()), ('snapshot_date', DateType()),
        ('status', StringType()), ('area', StringType()), ('employer_id', StringType()),
        ('employer_name', StringType()), ('name', StringType()), ('role', StringType()),
        ('experience', StringType()), ('schedule', StringType()), ('employment', StringType()),
        ('salary_from', LongType()), ('salary_to', LongType()), ('currency', StringType()),
        ('gross', BooleanType()),
        ('salary_net', DoubleType()),          # зарплата «на руки», руб. (только RUR, прошла проверки)
        ('skills', ListType(element_id=100, element_type=StringType(), element_required=False)),
        ('dup_rank', IntegerType()),           # 1 - первая из одинаковых (массовых) публикаций
    ]
    return Schema(*[NestedField(i + 1, n, t, required=False) for i, (n, t) in enumerate(f)])


def silver_spec(schema):
    src = schema.find_field('published_at').field_id
    return PartitionSpec(PartitionField(source_id=src, field_id=1000, transform=MonthTransform(),
                                        name='published_month'))


def gold_schema():
    f = [('stack_size', IntegerType()), ('stack', StringType()), ('n_vacancies', LongType()),
         ('n_salary', LongType()), ('median_salary', DoubleType()), ('min_n_rule', IntegerType())]
    return Schema(*[NestedField(i + 1, n, t, required=False) for i, (n, t) in enumerate(f)])


def drop_if_exists(catalog, name):
    if catalog.table_exists(name):
        catalog.purge_table(name)
