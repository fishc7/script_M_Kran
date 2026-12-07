#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Инкрементная запись журнала мастеров в wl_report_smr.

Файл «Сварка ДД.ММ.ГГГГ» — полный снимок листа ЖСР, не дельта за день.
Строка узнаётся по ключу Чертеж + №_Стыка + Дата_сварки.
Содержимое сравнивается по хешу столбцов отчёта, без date_load.

Неизменённые строки не переписываются: остаются rowid, date_load
и столбцы, которых нет в файле (Фактическое_Клеймо после очистки,
_Номер_сварного_шва_без_S_F_ и другие).
Изменённая строка обновляется на месте.
Новая строка вставляется.
Строка, которой больше нет в файле, остаётся: это история журнала.

WL_REPORT_SMR_FULL_RELOAD=1 — прежняя полная перезапись таблицы.
"""

import hashlib
import math
import os
import re
from datetime import datetime

import pandas as pd

TABLE_NAME = "wl_report_smr"
KEY_COLUMNS = ("Чертеж", "№_Стыка", "Дата_сварки")
HASH_COLUMN = "_load_hash"
HASH_EXCLUDE = {"date_load", HASH_COLUMN}
EMPTY_KEY_RATIO_LIMIT = 0.05


def _as_scalar(value):
    if hasattr(value, "item") and not isinstance(value, (str, bytes, bytearray)):
        try:
            return value.item()
        except Exception:
            return value
    return value


def norm_token(value):
    """Одинаковое текстовое представление для ключа и хеша."""
    value = _as_scalar(value)
    if value is None:
        return ""
    if isinstance(value, (datetime, pd.Timestamp)):
        ts = pd.Timestamp(value)
        if pd.isna(ts):
            return ""
        if ts.hour == ts.minute == ts.second == ts.microsecond == 0:
            return ts.strftime("%Y-%m-%d")
        return ts.strftime("%Y-%m-%d %H:%M:%S")
    try:
        if pd.isna(value):
            return ""
    except (TypeError, ValueError):
        pass
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, (int, float)):
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
            return ""
        if float(value) == int(float(value)):
            return str(int(float(value)))
        return format(float(value), ".10g")
    text = str(value).strip()
    if text.lower() in ("nan", "none", "nat", "<na>"):
        return ""
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}[ T]00:00:00(\.0+)?", text):
        return text[:10]
    if re.fullmatch(r"-?\d+\.0+", text):
        return text.split(".")[0]
    return text


def sql_value(value):
    value = _as_scalar(value)
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    return value


def _quote(name):
    return '"' + str(name).replace('"', '""') + '"'


def row_hash(tokens):
    payload = "\x1f".join(tokens)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _table_exists(conn):
    row = conn.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (TABLE_NAME,),
    ).fetchone()
    return row is not None


def _existing_columns(conn):
    return [row[1] for row in conn.execute(f"PRAGMA table_info({TABLE_NAME})")]


def _ensure_column(conn, column_name):
    if column_name in _existing_columns(conn):
        return
    conn.execute(f"ALTER TABLE {TABLE_NAME} ADD COLUMN {_quote(column_name)} TEXT")
    conn.commit()


def prepare_frame(df):
    """Копия отчёта с date_load и хешем строки."""
    work = df.copy().reset_index(drop=True)
    if "date_load" not in work.columns:
        work["date_load"] = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    hash_columns = [col for col in sorted(work.columns) if col not in HASH_EXCLUDE]
    hashes = []
    for idx in range(len(work)):
        tokens = [norm_token(work.at[idx, col]) for col in hash_columns]
        hashes.append(row_hash(tokens))
    work[HASH_COLUMN] = hashes
    return work, hash_columns


def _row_key(work, idx):
    return tuple(norm_token(work.at[idx, col]) for col in KEY_COLUMNS)


def _validate_keys(work, logger):
    missing = [col for col in KEY_COLUMNS if col not in work.columns]
    if missing:
        raise RuntimeError(
            "В отчёте нет столбцов ключа: "
            + ", ".join(missing)
            + ". Таблица не изменена."
        )
    if work.empty:
        raise RuntimeError("Файл отчёта пуст. Таблица не изменена.")

    empty_keys = 0
    for idx in range(len(work)):
        if _row_key(work, idx) == ("", "", ""):
            empty_keys += 1
    limit = max(50, int(len(work) * EMPTY_KEY_RATIO_LIMIT))
    if empty_keys > limit:
        raise RuntimeError(
            f"У {empty_keys} строк пустой ключ (чертёж, стык и дата). "
            "Таблица не изменена."
        )
    if empty_keys and logger:
        logger.info(f"Строк с пустым ключом: {empty_keys}")


def _chunked(items, size=400):
    for start in range(0, len(items), size):
        yield items[start:start + size]


def _replace_table(conn, work, logger):
    logger.warning(
        "Полная перезапись wl_report_smr. Столбцы, которых нет в файле, будут удалены."
    )
    work.to_sql(TABLE_NAME, conn, if_exists="replace", index=False)
    conn.commit()
    return {
        "inserted": len(work),
        "updated": 0,
        "unchanged": 0,
            "kept": 0,
            "deleted": 0,
            "mode": "replace",
        }


def _plan_changes(conn, work, hash_columns):
    """
    Совпадение хранимого хеша — строка не менялась с прошлой загрузки файла.
    Если хеша ещё нет, сравниваем сами столбцы: совпало — только записываем хеш,
    не трогая очищенные поля. Не совпало — обновляем строку целиком.
    """
    select = ["rowid", *KEY_COLUMNS, HASH_COLUMN, *hash_columns]
    sql = "SELECT " + ", ".join(
        "rowid" if col == "rowid" else _quote(col) for col in select
    )
    sql += f" FROM {TABLE_NAME}"
    hash_at = 1 + len(KEY_COLUMNS)
    content_at = hash_at + 1

    existing_by_key = {}
    for row in conn.execute(sql):
        key = tuple(norm_token(row[i + 1]) for i in range(len(KEY_COLUMNS)))
        content = row_hash(
            [norm_token(row[content_at + i]) for i in range(len(hash_columns))]
        )
        existing_by_key.setdefault(key, []).append({
            "rowid": row[0],
            "stored": norm_token(row[hash_at]),
            "content": content,
        })

    incoming_by_key = {}
    for idx in range(len(work)):
        incoming_by_key.setdefault(_row_key(work, idx), []).append(idx)

    unchanged = []
    hash_only = []
    updates = []
    inserts = []
    kept = []

    for key, indexes in incoming_by_key.items():
        pool = existing_by_key.get(key, [])
        used = set()
        by_stored = {}
        for pos, item in enumerate(pool):
            if item["stored"]:
                by_stored.setdefault(item["stored"], []).append(pos)

        pending = []
        for idx in indexes:
            digest = work.at[idx, HASH_COLUMN]
            bucket = by_stored.get(digest)
            if bucket:
                pos = bucket.pop()
                used.add(pos)
                unchanged.append(pool[pos]["rowid"])
            else:
                pending.append(idx)

        by_content = {}
        for pos, item in enumerate(pool):
            if pos in used or item["stored"]:
                continue
            by_content.setdefault(item["content"], []).append(pos)

        still = []
        for idx in pending:
            digest = work.at[idx, HASH_COLUMN]
            bucket = by_content.get(digest)
            if bucket:
                pos = bucket.pop()
                used.add(pos)
                hash_only.append((pool[pos]["rowid"], digest))
                unchanged.append(pool[pos]["rowid"])
            else:
                still.append(idx)

        leftover = [pool[pos]["rowid"] for pos in range(len(pool)) if pos not in used]
        while still and leftover:
            updates.append((leftover.pop(), still.pop()))
        inserts.extend(still)
        kept.extend(leftover)

    for key, items in existing_by_key.items():
        if key not in incoming_by_key:
            kept.extend(item["rowid"] for item in items)

    return unchanged, hash_only, updates, inserts, kept


def _apply_plan(conn, work, hash_only, updates, inserts):
    write_columns = [col for col in work.columns if col != HASH_COLUMN]
    write_columns.append(HASH_COLUMN)
    quoted = ", ".join(_quote(col) for col in write_columns)
    set_sql = ", ".join(f"{_quote(col)}=?" for col in write_columns)
    update_sql = f"UPDATE {TABLE_NAME} SET {set_sql} WHERE rowid=?"
    insert_sql = f"INSERT INTO {TABLE_NAME} ({quoted}) VALUES ({', '.join('?' for _ in write_columns)})"

    def values_of(idx):
        return [sql_value(work.at[idx, col]) for col in write_columns]

    for batch in _chunked(hash_only):
        conn.executemany(
            f"UPDATE {TABLE_NAME} SET {_quote(HASH_COLUMN)}=? WHERE rowid=?",
            [(digest, rowid) for rowid, digest in batch],
        )
    for batch in _chunked(updates):
        conn.executemany(
            update_sql,
            [values_of(idx) + [rowid] for rowid, idx in batch],
        )
    for batch in _chunked(inserts):
        conn.executemany(insert_sql, [values_of(idx) for idx in batch])
    conn.commit()


def _log_key_samples(logger, work, indexes, title):
    if not indexes or logger is None:
        return
    logger.info(title)
    for idx in indexes[:5]:
        logger.info(
            "  %s / %s / %s",
            work.at[idx, "Чертеж"],
            work.at[idx, "№_Стыка"],
            work.at[idx, "Дата_сварки"],
        )
    if len(indexes) > 5:
        logger.info("  ... и ещё %s", len(indexes) - 5)


def save_wl_report_smr(conn, df, logger=None):
    """
    Создаёт таблицу или синхронизирует её с текущим снимком отчёта.

    Returns:
        dict: inserted, updated, unchanged, kept, deleted, mode
    """
    if logger:
        logger.info("Инкрементная синхронизация wl_report_smr")

    work, hash_columns = prepare_frame(df)
    _validate_keys(work, logger)

    if os.environ.get("WL_REPORT_SMR_FULL_RELOAD") == "1":
        if logger:
            logger.info("Включена полная перезапись (WL_REPORT_SMR_FULL_RELOAD=1)")
        return _replace_table(conn, work, logger)

    if not _table_exists(conn):
        if logger:
            logger.info("Таблица wl_report_smr не найдена. Создаём и загружаем все строки.")
        work.to_sql(TABLE_NAME, conn, if_exists="replace", index=False)
        conn.commit()
        return {
            "inserted": len(work),
            "updated": 0,
            "unchanged": 0,
            "kept": 0,
            "deleted": 0,
            "mode": "create",
        }

    for column in work.columns:
        _ensure_column(conn, column)

    unchanged, hash_only, updates, inserts, kept = _plan_changes(conn, work, hash_columns)

    if logger:
        logger.info(
            "План: без изменений %s, обновить %s, добавить %s, оставить в истории %s",
            len(unchanged),
            len(updates),
            len(inserts),
            len(kept),
        )
        _log_key_samples(logger, work, inserts, "Примеры новых строк:")
        _log_key_samples(
            logger,
            work,
            [idx for _rowid, idx in updates],
            "Примеры изменённых строк:",
        )
        if hash_only:
            logger.info(
                "Хеш записан для %s строк, значения которых уже совпадали с файлом",
                len(hash_only),
            )

    try:
        _apply_plan(conn, work, hash_only, updates, inserts)
    except Exception:
        conn.rollback()
        raise

    if logger:
        logger.info(
            "Синхронизация выполнена: добавлено %s, обновлено %s, без изменений %s, оставлено в истории %s",
            len(inserts),
            len(updates),
            len(unchanged),
            len(kept),
        )

    return {
        "inserted": len(inserts),
        "updated": len(updates),
        "unchanged": len(unchanged),
        "kept": len(kept),
        "deleted": 0,
        "mode": "merge",
    }

