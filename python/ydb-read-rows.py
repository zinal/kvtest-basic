#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import os
import random
import string
import sys
import time
import ydb
import ydb.iam

key_type = ydb.BulkUpsertColumns().add_column("key", ydb.PrimitiveType.Utf8)

# Операции прогрева не входят в измерение чтения.
WARMUP_READS = 1000

def get_table_path(db_path,table_name, path=''):
    table_path = os.path.join(path, table_name)
    ydb_path = os.path.join(db_path, table_path)
    return ydb_path


def create_table(pool, db_path, table_name, path=''):
    """Создаёт таблицу для тестирования."""
    ydb_path = get_table_path(db_path,table_name,path=path)
    create_table_query = f"""
        PRAGMA TablePathPrefix("{db_path}");
        CREATE TABLE {table_name} (
            key Utf8,
            value Utf8,
            PRIMARY KEY (key)
        );
    """

    def fun(session: ydb.Session):
        # Creating Series table
        session.execute_scheme(create_table_query)

    start_create = time.monotonic()
    try:
        # In YDB, DDL is often executed via a transaction or directly depending on the driver/session usage.
        pool.retry_operation_sync(fun)
    except Exception as e:
        # If table already exists, we might want to ignore the error
        print(f"Error creating table: {e}")
        sys.exit(1)

    end_create = time.monotonic()

    print(f"Этап: Создание таблицы завершено за {end_create - start_create:.4f} сек.")
    return ydb_path


def generate_random_string(length=32):
    """Генерирует случайную строку заданной длины."""
    return ''.join(random.choices(string.ascii_letters + string.digits, k=length))


def insert_data(driver, table_path, total_records, batch_size):
    """Вставляет записи в таблицу с логикой UPSERT.

    Args:
        driver: YDB session
        table_path: Имя таблицы
        total_records: Общее количество записей для вставки
        batch_size: Размер транзакции

    Returns:
        Время вставки данных в секундах и время на запись (мс/строка)
    """
    column_types = (
        ydb.BulkUpsertColumns()
        .add_column("key", ydb.OptionalType(ydb.PrimitiveType.Utf8))
        .add_column("value", ydb.OptionalType(ydb.PrimitiveType.Utf8))
    )
    start_insert = time.monotonic()
    last_report_count = 0
    last_report_time = start_insert

    print(f"Начинаю вставку {total_records} записей, по {batch_size} за транзакцию...")

    for i in range(0, total_records, batch_size):
        current_batch_size = min(batch_size, total_records - i)
        data = []

        for j in range(current_batch_size):
            idx = i + j
            key = f"key_{idx}"
            value = generate_random_string()
            data.append({'key': key, 'value': value})

        driver.table_client.bulk_upsert(table_path, data, column_types)

        current_total = i + current_batch_size
        if current_total >= last_report_count + 100_000 or current_total == total_records:
            now = time.monotonic()
            duration = now - last_report_time
            rows_in_block = current_total - last_report_count
            ms_per_row_block = (duration / rows_in_block) * 1000 if rows_in_block > 0 else 0
            print(
                f"Вставлено {current_total} из {total_records}. За последние {rows_in_block} записей: {duration:.4f} сек ({ms_per_row_block:.6f} мс/строка)")
            last_report_count = current_total
            last_report_time = now

    end_insert = time.monotonic()
    duration_insert = end_insert - start_insert
    ms_per_row_total = (duration_insert / total_records) * 1000
    print(
        f"Этап: Вставка {total_records} строк данных завершена за {duration_insert:.4f} сек. ({ms_per_row_total:.6f} мс/строка)")

    return duration_insert, ms_per_row_total


def get_record_execute(pool: ydb.QuerySessionPool, table_path: str, key: str):
    qtext = f"DECLARE $key AS Utf8; SELECT `value` FROM `{table_path}` WHERE `key` = $key"

    def fun(session: ydb.QuerySession):
        with session.execute(
                query=qtext,
                parameters={"$key": key}
        ) as rs:
            for i in rs:
                return i.rows[0].value

    return pool.retry_operation_sync(fun)


def get_record_from_table(driver: ydb.Driver, table_path: str, key: str):
    key_type = ydb.BulkUpsertColumns().add_column("key", ydb.PrimitiveType.Utf8)
    key_range = [
        {'key': key}
    ]

    rs = driver.table_client.read_rows(
        table_path,
        keys=key_range,
        key_types = key_type,
        columns=("value",)
    )
    #print(f"rs: {rs}")
    if rs:
        return rs.rows[0].value




def read_random_records_execute(driver, table_name, count, key_range):
    """Читает случайные записи из таблицы.

    Args:
        pool: YDB session
        table_name: Имя таблицы
        count: Количество записей для чтения
        key_range: Диапазон ключей

    Returns:
        Время чтения в секундах и время на чтение (мс/запись)
    """

    print(
        f"Прогрев: {WARMUP_READS} операций чтения через transaction.execute "
        f"(не входят в измерение)..."
    )
    with ydb.QuerySessionPool(driver) as pool:
        for _ in range(WARMUP_READS):
            key = f"key_{random.randint(0, key_range - 1)}"
            get_record_execute(pool, table_name, key)

        print(f"Начинаю чтение {count} случайных записей через transaction.execute...")
        start_read = time.monotonic()
        for _ in range(count):
            key = f"key_{random.randint(0, key_range - 1)}"
            get_record_execute(pool, table_name, key)

        end_read = time.monotonic()
        duration_read = end_read - start_read
        ms_per_read = (duration_read / count) * 1000
        print(f"Этап: Чтение {count} записей завершено за {duration_read:.4f} сек. ({ms_per_read:.6f} мс/чтение)")

        return duration_read, ms_per_read


def read_random_records_table(driver, table_name, count, key_range):
    """Читает случайные записи из таблицы.

    Args:
        driver: YDB driver
        table_name: Имя таблицы
        count: Количество записей для чтения
        key_range: Диапазон ключей

    Returns:
        Время чтения в секундах и время на чтение (мс/запись)
    """

    print(
        f"Прогрев: {WARMUP_READS} операций чтения через read_table "
        f"(не входят в измерение)..."
    )
    for _ in range(WARMUP_READS):
        key = f"key_{random.randint(0, key_range - 1)}"
        get_record_from_table(driver, table_name, key)

    print(f"Начинаю чтение {count} случайных записей через read_table...")
    start_read = time.monotonic()
    for _ in range(count):
        key = f"key_{random.randint(0, key_range - 1)}"
        get_record_from_table(driver, table_name, key)

    end_read = time.monotonic()
    duration_read = end_read - start_read
    ms_per_read = (duration_read / count) * 1000
    print(f"Этап: Чтение {count} записей завершено за {duration_read:.4f} сек. ({ms_per_read:.6f} мс/чтение)")

    return duration_read, ms_per_read



def read_random_records_retries(driver, table_name, count, key_range):
    """Читает случайные записи из таблицы.

    Args:
        pool: YDB session
        table_name: Имя таблицы
        count: Количество записей для чтения
        key_range: Диапазон ключей

    Returns:
        Время чтения в секундах и время на чтение (мс/запись)
    """
    qtext = f"DECLARE $key AS Utf8; SELECT `value` FROM `{table_name}` WHERE `key` = $key"

    print(
        f"Прогрев: {WARMUP_READS} операций чтения через execute_with_retries "
        f"(не входят в измерение)..."
    )
    with ydb.QuerySessionPool(driver) as pool:
        for _ in range(WARMUP_READS):
            key = f"key_{random.randint(0, key_range - 1)}"
            rs = pool.execute_with_retries(qtext, {'$key': key})
            _ = rs[0].rows[0].value

        print(f"Начинаю чтение {count} случайных записей через execute_with_retries...")
        start_read = time.monotonic()
        for _ in range(count):
            key = f"key_{random.randint(0, key_range - 1)}"
            rs = pool.execute_with_retries(qtext, {'$key': key})
            _ = rs[0].rows[0].value

        end_read = time.monotonic()
        duration_read = end_read - start_read
        ms_per_read = (duration_read / count) * 1000
        print(f"Этап: Чтение {count} записей завершено за {duration_read:.4f} сек. ({ms_per_read:.6f} мс/чтение)")


def load_root_certificates(path):
    """PEM корневого сертификата для TLS.

    Явный путь имеет приоритет над YDB_SSL_ROOT_CERTIFICATES_FILE.
    Без пути канал остаётся таким, как задаёт схема endpoint (grpc:// или grpcs://).
    """
    if not path:
        path = os.getenv("YDB_SSL_ROOT_CERTIFICATES_FILE")
    if not path:
        return None
    if not os.path.isfile(path):
        print(f"Файл корневого сертификата не найден: {path}", file=sys.stderr)
        sys.exit(1)
    with open(path, "rb") as cert_file:
        data = cert_file.read()
    print(f"TLS: корневой сертификат {path}")
    return data


def get_credentials():
    """Ключ сервисного аккаунта из YDB_SA_FILE, иначе логин и пароль из YDB_USER / YDB_PASSWORD."""
    sa_file = (os.getenv("YDB_SA_FILE") or "").strip()
    if sa_file:
        if not os.path.isfile(sa_file):
            print(f"Файл ключа сервисного аккаунта не найден: {sa_file}", file=sys.stderr)
            sys.exit(1)
        print(f"Аутентификация: ключ сервисного аккаунта {sa_file}")
        return ydb.iam.ServiceAccountCredentials.from_file(sa_file)
    user = os.getenv("YDB_USER")
    if user:
        password = os.getenv("YDB_PASSWORD", "")
        print(f"Аутентификация: пользователь {user}")
        return ydb.StaticCredentials.from_user_password(user, password)
    return ydb.credentials_from_env_variables()


def get_driver(args):
    root_certificates = load_root_certificates(args.ca_file)
    if args.endpoint.startswith("grpcs://") and root_certificates is None:
        print("TLS: сертификат не задан, используется сертификат Yandex Cloud по умолчанию.")
    if args.disable_discovery:
        print(f"Discovery: отключён, запросы идут только на {args.endpoint}")
    else:
        print("Discovery: включён")
    driver_config = ydb.DriverConfig(
        endpoint=args.endpoint,
        database=args.database,
        credentials=get_credentials(),
        root_certificates=root_certificates,
        disable_discovery=args.disable_discovery,
    )
    return ydb.Driver(driver_config)


def run_test(args):
    """Основная функция тестирования производительности YDB."""
    driver = None
    try:
        # 1. Подключение к YDB
        driver = get_driver(args)
        driver.wait(timeout=5, fail_fast=True)
        table_path = get_table_path(args.database, args.table_name)
        # 1.5 Удаление таблицы (если запрошено)
        if args.drop_table:
            try:
                driver.table_client.drop_table(table_path)
                print(f"Таблица {table_path} удалена.")
            except ydb.SchemeError as e:
                print(f"Не удалось удалить таблицу {table_path} (возможно, она уже удалена): {e}")

        with ydb.SessionPool(driver) as pool:
            print("Подключение к YDB установлено.")


            # 2. Создание таблицы (если не пропущено)
            if not args.skip_setup:
                table_path = create_table(pool, args.database, args.table_name)

                # 3. Вставка данных (если не пропущено)
                insert_data(driver, table_path,
                            args.total_records, args.batch_size)
            else:
                print("Пропущен этап настройки (создание и вставка).")

            # 4. Чтение случайных записей
        if args.read_mode == "retries":
            read_random_records_retries(driver, table_path, args.read_count, args.total_records)
        elif args.read_mode == "table":
            read_random_records_table(driver, table_path, args.read_count, args.total_records)
        else:
            read_random_records_execute(driver, table_path, args.read_count, args.total_records)

    finally:
        if driver:
            driver.stop()
            print(f"Соединение с YDB/{args.read_mode} закрыто.")


# Константы (оригинальные значения из MySQL версии)
TABLE_NAME = "od_test_table"
TOTAL_RECORDS = 1_000_000
BATCH_SIZE = 10000
READ_COUNT = 10000

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Тест производительности YDB")
    parser.add_argument("-d", "--database", type=str, required=True,
                        help="Имя базы данных (/Root/test)")
    parser.add_argument("-e", "--endpoint", type=str, default="grpc://localhost:2136",
                        help="endpoint для YDB (по умолчанию: grpc://localhost:2136; для TLS: grpcs://host:port)")
    parser.add_argument("--ca-file", type=str, default=None,
                        help="PEM корневого сертификата для TLS. "
                             "Если не задан, берётся YDB_SSL_ROOT_CERTIFICATES_FILE. "
                             "Ключ сервисного аккаунта: переменная YDB_SA_FILE (приоритетнее логина). "
                             "Логин и пароль: переменные YDB_USER и YDB_PASSWORD")
    parser.add_argument("--table-name", type=str, default=TABLE_NAME, help="Имя таблицы")
    parser.add_argument("--drop-table", action="store_true", help="Удалить таблицу перед началом теста")
    parser.add_argument("--skip-setup", action="store_true", help="Пропустить создание таблицы и вставку данных")
    parser.add_argument("--disable-discovery", action="store_true",
                        help="Не выполнять Discovery и направлять запросы только на указанный endpoint")
    parser.add_argument("--total-records", type=int, default=TOTAL_RECORDS, help="Общее количество записей")
    parser.add_argument("--batch-size", type=int, default=BATCH_SIZE, help="Размер транзакции")
    parser.add_argument("--read-count", type=int, default=READ_COUNT, help="Количество чтений")
    parser.add_argument("--read-mode", type=str,
                        default="execute",
                        choices=["execute", "retries", "table"]
                        , help="Режим чтения")

    run_test(parser.parse_args())
