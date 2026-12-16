# -*- coding: utf-8 -*-
"""Сверяет журнал ремонтов с НК и дописывает только однозначные пропуски."""

import sqlite3
import os
from pathlib import Path
import re
import sys
from collections import Counter, defaultdict

# Проверяем, нужно ли использовать PostgreSQL
USE_POSTGRESQL = os.environ.get('USE_POSTGRESQL', 'false').lower() == 'true'

if USE_POSTGRESQL:
    try:
        import psycopg2
        from psycopg2.extras import RealDictCursor
        try:
            from config import DB_CONFIG
        except ImportError:
            # Используем переменные окружения
            DB_CONFIG = {
                'host': os.environ.get('PG_HOST', 'localhost'),
                'port': int(os.environ.get('PG_PORT', '5432')),
                'database': os.environ.get('PG_DATABASE', 'Test_OGS'),
                'user': os.environ.get('PG_USER', 'postgres'),
                'password': os.environ.get('PG_PASSWORD', 'Fishc1979')
            }
    except ImportError:
        print("WARNING: psycopg2 не установлен, используем SQLite")
        USE_POSTGRESQL = False

def get_db_connection(db_path=None):
    """Создает соединение с базой данных (PostgreSQL или SQLite)"""
    if USE_POSTGRESQL and db_path is None:
        # Подключение к PostgreSQL
        print(f"Подключение к PostgreSQL: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}")
        conn = psycopg2.connect(
            host=DB_CONFIG['host'],
            port=DB_CONFIG['port'],
            database=DB_CONFIG['database'],
            user=DB_CONFIG['user'],
            password=DB_CONFIG['password'],
            connect_timeout=10
        )
        # Создаем курсор с RealDictCursor для совместимости с sqlite3.Row
        conn.cursor_factory = RealDictCursor
        return conn
    else:
        # Подключение к SQLite (старый код)
        project_root = Path(__file__).parent.parent.parent
        db_path = Path(db_path) if db_path is not None else project_root / 'database' / 'BD_Kingisepp' / 'M_Kran_Kingesepp.db'
        
        print(f"Путь к БД: {db_path}")
        print(f"БД существует: {db_path.exists()}")
        
        conn = sqlite3.connect(db_path.resolve().as_uri() + '?mode=rw', uri=True, timeout=30.0)
        conn.row_factory = sqlite3.Row
        
        return conn

def text(value):
    return "" if value is None else str(value).strip()


def status_key(value):
    return " ".join(text(value).casefold().split())


DEFECT_STATUSES = {"не годен", "негоден", "н/п", "ремонт", "рмо", "вырез", "вырезать"}
SOURCE_COLUMNS = (
    "app_row_id", "Статус_РК", "Чертеж", "Линия", "Номер_стыка", "Диаметр_1", "Толщина_1",
    "Дата_сварки", "Примечания_заключений", "Заявленны_виды_контроля",
)
TARGET_COLUMNS = (
    "app_row_id", "Чертеж", "Линия", "Диаметр и толщина стенки", "№ стыка", "Дата сварки",
    "Размер выборки (длина, ширина, глубина), мм", "Способ и результаты контроля выборки", "Марка стали",
)


def location(drawing, line, joint):
    """Сходство номеров — только запрет автоматической вставки, не доказательство совпадения."""
    drawing, line, joint = (text(v).upper() for v in (drawing, line, joint))
    if not all((drawing, line, joint)):
        return None
    if drawing.startswith("CCC-NAG-"):
        drawing = "G" + drawing[1:]
    head, sep, tail = line.rpartition("-")
    if sep and tail.isascii() and tail.isdigit():
        line = head + "-" + (tail.lstrip("0") or "0")
    match = re.fullmatch(r"[FS]?-?([0-9]+)(.*)", joint)
    if match:
        joint = (match[1].lstrip("0") or "0") + match[2]
    return drawing, line, joint


def is_coupon(row):
    return any(text(row[column]).upper().startswith(("КСС", "KSS")) for column in ("Линия", "Номер_стыка"))


def select_rows(cursor, table, columns):
    cursor.execute(f'SELECT {", ".join(chr(34) + c + chr(34) for c in columns)} FROM {table}')
    return cursor.fetchall()


def analyze_repair_log(cursor):
    source = defaultdict(list)
    eligible = set()
    source_defect_rows = 0
    coupon_rows = 0
    missing_id = 0
    for row in select_rows(cursor, "logs_lnk", SOURCE_COLUMNS):
        ident = text(row["app_row_id"])
        if ident:
            source[ident].append(row)
        if status_key(row["Статус_РК"]) not in DEFECT_STATUSES:
            continue
        source_defect_rows += 1
        if is_coupon(row):
            coupon_rows += 1
        elif not ident:
            missing_id += 1
        else:
            eligible.add(ident)

    target = defaultdict(list)
    target_locations = set()
    off_source = 0
    for row in select_rows(cursor, "weld_repair_log", ("app_row_id", "Чертеж", "Линия", "№ стыка")):
        ident = text(row["app_row_id"])
        target[ident].append(row)
        key = location(row["Чертеж"], row["Линия"], row["№ стыка"])
        if key is not None:
            target_locations.add(key)
        off_source += int(ident not in source)

    to_add = []
    blocked = Counter()
    pending = defaultdict(list)
    for ident in sorted(eligible - target.keys()):
        rows = source[ident]
        if len(rows) != 1:
            blocked["повтор или конфликт app_row_id в НК"] += 1
            continue
        row = rows[0]
        key = location(row["Чертеж"], row["Линия"], row["Номер_стыка"])
        if key is None:
            blocked["неполный ключ стыка"] += 1
        elif key in target_locations:
            blocked["стык уже есть под другим ID"] += 1
        else:
            pending[key].append(row)
    for rows in pending.values():
        if len(rows) == 1:
            to_add.append(rows[0])
        else:
            blocked["разные ID одного стыка в новых строках"] += len(rows)

    report = {
        "source_defect_rows": source_defect_rows,
        "coupon_rows": coupon_rows,
        "missing_id": missing_id,
        "target_count": sum(map(len, target.values())),
        "eligible_ids": len(eligible),
        "covered_ids": len(eligible & target.keys()),
        "off_source": off_source,
        "outside_defects": sum(len(target[key]) for key in target.keys() & source.keys() if key not in eligible),
        "target_repeated_ids": sum(len(rows) > 1 for ident, rows in target.items() if ident),
        "source_repeated_ids": sum(len(source[key]) > 1 for key in eligible),
        "blocked": dict(blocked),
        "to_add": to_add,
    }
    return report


def print_repair_report(report, added=None):
    print(f"Строк НК с отрицательным РК/Н/П: {report['source_defect_rows']}. "
          f"КСС отдельно: {report['coupon_rows']}; без ID: {report['missing_id']}.")
    print(f"ID дефектов в источнике: {report['eligible_ids']}; "
          f"уже в журнале: {report['covered_ids']}.")
    print(f"Журнал ремонтов: {report['target_count']} строк, "
          f"из них без ID в текущей выгрузке: {report['off_source']}; "
          f"с ID, но вне списка дефектов: {report['outside_defects']}.")
    print(f"Повторяющиеся ID: в журнале {report['target_repeated_ids']}, "
          f"среди дефектов НК {report['source_repeated_ids']}.")
    for reason, count in sorted(report["blocked"].items()):
        print(f"На сверку, {reason}: {count}")
    if added is None:
        print(f"Однозначно недостающих: {len(report['to_add'])}. Только проверка, записей не меняли.")
    else:
        print(f"Добавлено: {added}. Удалено и перезаписано: 0.")


def insert_rows(cursor, report, is_postgres):
    if not report["to_add"]:
        return 0
    placeholder = "%s" if is_postgres else "?"
    # Марку стали берём только при единственном непустом значении по прежнему ключу.
    steel = defaultdict(set)
    if is_postgres:
        cursor.execute("SELECT column_name FROM information_schema.columns "
                       "WHERE table_schema = current_schema() AND table_name = 'wl_china'")
        columns = {r["column_name"] for r in cursor.fetchall()}
    else:
        cursor.execute("PRAGMA table_info(wl_china)")
        columns = {r[1] for r in cursor.fetchall()}
    steel_cols = ("Номер_чертежа", "_Номер_сварного_шва_без_S_F_", "Базовый_материал_1")
    if set(steel_cols) <= columns:
        for row in select_rows(cursor, "wl_china", steel_cols):
            d, j, material = (text(row[col]) for col in steel_cols)
            if material:
                steel[d, j].add(material)
    values = []
    for row in report["to_add"]:
        d, l, j = (text(row[col]) for col in ("Чертеж", "Линия", "Номер_стыка"))
        dia, wall = (text(row[col]) for col in ("Диаметр_1", "Толщина_1"))
        materials = steel[d, j]
        values.append((
            text(row["app_row_id"]), d, l, f"{dia}х{wall}" if dia and wall else (dia or wall),
            j, text(row["Дата_сварки"]), text(row["Примечания_заключений"]),
            text(row["Заявленны_виды_контроля"]), next(iter(materials)) if len(materials) == 1 else "",
        ))
    sql_cols = ", ".join('"' + col + '"' for col in TARGET_COLUMNS)
    cursor.executemany(
        f"INSERT INTO weld_repair_log ({sql_cols}) VALUES ({', '.join([placeholder] * len(TARGET_COLUMNS))})",
        values,
    )
    if cursor.rowcount != len(values):
        raise RuntimeError("Число вставленных строк не соответствует плану; запись отменена")
    return len(values)


def reconcile_repair_log(conn, *, apply=False):
    """На входе — отдельное соединение; существующие записи неизменны."""
    is_postgres = not isinstance(conn, sqlite3.Connection)
    cursor = conn.cursor()
    try:
        if is_postgres:
            cursor.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ" + ("" if apply else " READ ONLY"))
            if apply:
                cursor.execute("LOCK TABLE weld_repair_log IN SHARE ROW EXCLUSIVE MODE")
        else:
            if not apply:
                cursor.execute("PRAGMA query_only=ON")
            cursor.execute("BEGIN IMMEDIATE" if apply else "BEGIN")
        report = analyze_repair_log(cursor)
        if apply:
            added = insert_rows(cursor, report, is_postgres)
            conn.commit()
        else:
            added = None
            conn.rollback()
        return report, added
    except Exception:
        conn.rollback()
        raise
    finally:
        cursor.close()


def _run(*, apply, db_path=None, web=False):
    conn = None
    try:
        conn = get_db_connection() if db_path is None else get_db_connection(db_path)
        report, added = reconcile_repair_log(conn, apply=apply)
        print_repair_report(report, added)
        if web:
            summary = f"Добавлено {added}" if apply else f"К добавлению {len(report['to_add'])}"
            summary += f" · Без связи по ID {report['off_source']}"
            notes = (report["off_source"] or report["outside_defects"] or report["source_repeated_ids"] or
                     report["target_repeated_ids"] or report["blocked"] or report["coupon_rows"] or report["missing_id"])
            return {"success": True, "has_notes": bool(notes), "summary": summary}
        return True
    except Exception as exc:
        print(f"Ошибка сверки журнала ремонтов: {exc}")
        return False
    finally:
        if conn is not None:
            conn.close()


def check_weld_repair_log(db_path=None):
    return _run(apply=False, db_path=db_path)


def sync_weld_repair_log(db_path=None):
    return _run(apply=True, db_path=db_path)


def run_script():
    """Сверка и дозапись недостающего из ETL-интерфейса."""
    return _run(apply=True, web=True)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Сверка журнала ремонтов без удаления")
    parser.add_argument("--db", type=Path)
    parser.add_argument("--apply", action="store_true", help="Дописать только однозначно недостающее")
    args = parser.parse_args()
    sys.exit(0 if _run(apply=args.apply, db_path=args.db) else 1)

