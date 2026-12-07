#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Сопоставление заголовков отчёта мастеров со столбцами wl_report_smr.

Знакомые заголовки подставляются сами. Незнакомые нужно выбрать в окне
загрузки: выбор хранится в таблице wl_report_smr_header_map и используется
снова, пока заголовок в файле не изменится.
"""

import glob
import os
import re
import sqlite3
from datetime import datetime

import pandas as pd

TABLE_NAME = "wl_report_smr"
MAP_TABLE = "wl_report_smr_header_map"
SKIP_TARGET = "__skip__"
NEW_TARGET = "__new__"
SHEET_PREFERENCE = ("стыки", "жср")

# Ключ заголовка после нормализации -> столбец базы.
BUILTIN_MAP = {
    "№": "№",
    "титул": "Титул",
    "№ стыка": "№_Стыка",
    "№стыка": "№_Стыка",
    "дата сварки": "Дата_сварки",
    "линия": "ЛИНИЯ",
    "чертеж": "Чертеж",
    "dn": "DN",
    "соединение": "СОЕДИНЕНИЕ_",
    "сталь": "СТАЛЬ",
    "клеймо": "КЛЕЙМО",
    "факт": "Факт",
    "спул": "Спул",
    "калибр": "КАЛИБР",
    "калибр детали": "Калибр_Детали",
    "клеймо.1": "КЛЕЙМО_1",
    "клеймо 1": "КЛЕЙМО_1",
    "ревизия": "Ревизия",
    "подал": "подал",
}


def header_key(value):
    text = "" if value is None else str(value).replace("\xa0", " ")
    text = text.strip().lower().replace("ё", "е")
    text = re.sub(r"\s+", " ", text)
    return text


def is_blank_header(name):
    text = "" if name is None else str(name).strip()
    if not text or text.lower() in ("nan", "none"):
        return True
    return re.match(r"^unnamed:\s*\d+$", text, flags=re.IGNORECASE) is not None


def column_label(name, index):
    if is_blank_header(name):
        return f"столбец {index + 1} без заголовка"
    return str(name).strip()


def clean_column_name(col):
    if col is None or (isinstance(col, float) and pd.isna(col)):
        return "unnamed_column"
    text = str(col).strip()
    if not text:
        return "unnamed_column"
    return (
        text.replace(" ", "_")
        .replace("-", "_")
        .replace(".", "_")
        .replace("\n", "_")
        .replace("\r", "_")
    )


def latest_excel_file(directory):
    date_pattern = re.compile(r"(\d{1,2}\.\d{1,2}\.\d{4})")
    dated = []
    for path in glob.glob(os.path.join(directory, "*.xlsx")):
        name = os.path.basename(path)
        if name.startswith("~$"):
            continue
        match = date_pattern.search(name)
        if not match:
            continue
        try:
            dated.append((datetime.strptime(match.group(1), "%d.%m.%Y"), path))
        except ValueError:
            continue
    if not dated:
        raise FileNotFoundError(f"В папке нет Excel-файла с датой в имени: {directory}")
    return max(dated, key=lambda item: item[0])[1]


def choose_sheet(path):
    book = pd.ExcelFile(path)
    folded = {name.casefold(): name for name in book.sheet_names}
    for candidate in SHEET_PREFERENCE:
        if candidate in folded:
            return folded[candidate]
    names = ", ".join(book.sheet_names)
    raise RuntimeError(f"В файле нет листа «стыки» или «ЖСР». Листы: {names}")


def _ensure_map_table(conn):
    conn.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {MAP_TABLE} (
            header_key TEXT PRIMARY KEY,
            source_header TEXT NOT NULL,
            target_column TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    conn.commit()


def load_saved_map(db_path):
    conn = sqlite3.connect(db_path)
    try:
        _ensure_map_table(conn)
        rows = conn.execute(
            f"SELECT header_key, source_header, target_column FROM {MAP_TABLE}"
        ).fetchall()
    finally:
        conn.close()
    return {key: {"source_header": source, "target_column": target} for key, source, target in rows}


def list_db_columns(db_path):
    conn = sqlite3.connect(db_path)
    try:
        rows = conn.execute(f"PRAGMA table_info({TABLE_NAME})").fetchall()
    finally:
        conn.close()
    hidden = {"_load_hash", "date_load"}
    return [row[1] for row in rows if row[1] not in hidden]


def _sample_value(series):
    for value in series:
        if pd.isna(value):
            continue
        text = str(value).strip()
        if not text or text.lower() in ("nan", "none"):
            continue
        if len(text) > 80:
            return text[:77] + "..."
        return text
    return ""


def describe_columns(df, db_path):
    saved = load_saved_map(db_path)
    described = []
    for index, name in enumerate(df.columns):
        raw_name = "" if is_blank_header(name) else str(name).strip()
        key = header_key(name if not is_blank_header(name) else f"__blank_{index + 1}")
        if is_blank_header(name):
            key = f"столбец {index + 1} без заголовка"
        label = column_label(name, index)
        status = "unknown"
        target = ""
        origin = ""
        if key in saved:
            status = "saved"
            target = saved[key]["target_column"]
            origin = "saved"
        else:
            builtin = BUILTIN_MAP.get(header_key(raw_name))
            if builtin:
                status = "builtin"
                target = builtin
                origin = "builtin"
        described.append({
            "index": index + 1,
            "header": label,
            "header_key": key,
            "source_header": raw_name or label,
            "sample": _sample_value(df.iloc[:, index]),
            "status": status,
            "target": target,
            "origin": origin,
        })
    return described


def preview_header_map(excel_dir, db_path):
    path = latest_excel_file(excel_dir)
    sheet = choose_sheet(path)
    df = pd.read_excel(path, sheet_name=sheet, nrows=8)
    columns = describe_columns(df, db_path)
    unknown = [item for item in columns if item["status"] == "unknown"]
    return {
        "file_name": os.path.basename(path),
        "file_path": path,
        "sheet": sheet,
        "needs_choice": bool(unknown),
        "columns": columns,
        "unknown": unknown,
        "db_columns": list_db_columns(db_path),
    }


def _unique_name(base, used):
    name = base or "Новый_столбец"
    if name not in used:
        used.add(name)
        return name
    number = 2
    while f"{name}_{number}" in used:
        number += 1
    name = f"{name}_{number}"
    used.add(name)
    return name


def save_header_choices(db_path, choices, reserved_targets=None):
    """
    choices: список {header_key, source_header, target}.
    target: имя столбца базы, __skip__ или __new__.
    reserved_targets: столбцы, уже занятые знакомыми заголовками этого файла.
    """
    if not choices:
        raise RuntimeError("Нет выбранных заголовков для сохранения")

    existing = set(list_db_columns(db_path))
    saved = load_saved_map(db_path)
    used = set(existing)
    reserved = set(reserved_targets or [])
    for item in saved.values():
        if item["target_column"] != SKIP_TARGET:
            used.add(item["target_column"])

    resolved = []
    seen_targets = {}
    for choice in choices:
        key = str(choice.get("header_key") or "").strip()
        source = str(choice.get("source_header") or key).strip()
        target = str(choice.get("target") or "").strip()
        if not key:
            raise RuntimeError("Пустой заголовок в сопоставлении")
        if not target:
            raise RuntimeError(f"Для «{source}» не выбран столбец")
        if target == NEW_TARGET:
            base = clean_column_name(source if not source.startswith("столбец ") else key.replace(" ", "_"))
            target = _unique_name(base, used)
        elif target == SKIP_TARGET:
            pass
        elif target in seen_targets or target in reserved:
            other = seen_targets.get(target, "другой заголовок этого файла")
            raise RuntimeError(
                f"Столбец «{target}» уже занят ({other}), его нельзя назначить «{source}»"
            )
        else:
            seen_targets[target] = source
            used.add(target)
        resolved.append((key, source, target))

    now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    conn = sqlite3.connect(db_path)
    try:
        _ensure_map_table(conn)
        conn.executemany(
            f"""
            INSERT INTO {MAP_TABLE} (header_key, source_header, target_column, updated_at)
            VALUES (?, ?, ?, ?)
            ON CONFLICT(header_key) DO UPDATE SET
                source_header = excluded.source_header,
                target_column = excluded.target_column,
                updated_at = excluded.updated_at
            """,
            [(key, source, target, now) for key, source, target in resolved],
        )
        conn.commit()
    finally:
        conn.close()
    return [{"header_key": key, "source_header": source, "target": target} for key, source, target in resolved]


def apply_header_map(df, db_path, logger=None):
    """Переименовывает столбцы по словарю. Незнакомый заголовок останавливает загрузку."""
    described = describe_columns(df, db_path)
    unknown = [item["header"] for item in described if item["status"] == "unknown"]
    if unknown:
        names = ", ".join(unknown)
        raise RuntimeError(
            "Нужно сопоставить заголовки перед загрузкой: "
            + names
            + ". Откройте загрузку отчёта мастеров в веб-интерфейсе и выберите столбцы."
        )

    rename = {}
    drop = []
    used = set()
    for item, raw_name in zip(described, df.columns):
        target = item["target"]
        if target == SKIP_TARGET:
            drop.append(raw_name)
            if logger:
                logger.info("Столбец «%s» не загружается", item["header"])
            continue
        if target in used:
            raise RuntimeError(f"Столбец базы «{target}» назначен двум заголовкам файла")
        used.add(target)
        rename[raw_name] = target
        if logger:
            logger.info("Заголовок «%s» -> %s", item["header"], target)

    mapped = df.rename(columns=rename)
    if drop:
        mapped = mapped.drop(columns=drop)
    return mapped
