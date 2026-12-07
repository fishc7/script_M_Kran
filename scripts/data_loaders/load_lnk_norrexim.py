# -*- coding: utf-8 -*-
"""
Догрузка журнала НГС Норрексим в logs_lnk.

Папка: D:\МК_Кран\МК_Кран_Кингесеп\НОРРЕКСИМ\ЛНК_Норрексим\НГС\Журнал_НК_Норрексим

Выбор файла, чтение, имена столбцов, даты и номера заключений — как у журнала
НК/Журнал в load_lnk_data.py. Таблица logs_lnk не пересоздаётся: перед вставкой
удаляются только строки с Источник=NGS_NORREXIM.

Правки чертежей и подстановка по app_row_id из журнала М-Кран сюда не входят:
они остаются только в загрузке НК/Журнал.

Запускать после load_lnk_data.py и до load_lnk_nk_aks.py.
"""

import os
import re
import sys
from datetime import datetime

import pandas as pd

try:
    from ..utilities.date_format import normalize_logs_lnk_date
    from .load_lnk_data import (
        _create_sqlite_connection,
        _execute_write_with_retry,
        _resolve_db_path,
        clean_value,
        get_date_from_filename,
    )
    from .normalization_functions import STATUS_MAPPING
except ImportError:
    _cd = os.path.dirname(os.path.abspath(__file__))
    _ud = os.path.join(os.path.dirname(_cd), 'utilities')
    if _cd not in sys.path:
        sys.path.insert(0, _cd)
    if _ud not in sys.path:
        sys.path.insert(0, _ud)
    from date_format import normalize_logs_lnk_date
    from load_lnk_data import (
        _create_sqlite_connection,
        _execute_write_with_retry,
        _resolve_db_path,
        clean_value,
        get_date_from_filename,
    )
    from normalization_functions import STATUS_MAPPING

LOGS_LNK_SOURCE_NORREXIM = 'NGS_NORREXIM'
NORREXIM_JOURNAL_FOLDER = (
    r'D:\МК_Кран\МК_Кран_Кингесеп\НОРРЕКСИМ\ЛНК_Норрексим\НГС\Журнал_НК_Норрексим'
)

_RAW_PRINT = print


def print(*args, **kwargs):  # type: ignore[override]
    try:
        _RAW_PRINT(*args, **kwargs)
    except ValueError:
        pass


def _clean_for_sql(col_name):
    """Та же очистка имён столбцов, что в load_lnk_data.load_data."""
    if pd.isna(col_name):
        return 'unnamed_column'
    col_str = str(col_name)
    col_str = col_str.replace(' ', '_').replace('-', '_')
    col_str = col_str.replace('%', 'проц')
    remove_chars = '()[]{}\'"\\;,:!?@#$%^&*+=|/<>~`'
    col_str = col_str.translate(str.maketrans('', '', remove_chars))
    col_str = re.sub(r'_+', '_', col_str)
    col_str = col_str.strip('_')
    return col_str if col_str else 'unnamed_column'


def _resolve_norrexim_folder():
    """Папка журнала НГС Норрексим. По умолчанию — фиксированный каталог на диске."""
    override = (os.environ.get('NK_NORREXIM_JOURNAL_FOLDER') or '').strip()
    raw = override or NORREXIM_JOURNAL_FOLDER
    return os.path.normpath(os.path.abspath(raw))


def _collect_excel_files(folder):
    excel_files = []
    if not folder or not os.path.isdir(folder):
        return excel_files
    main_files = [
        f for f in os.listdir(folder)
        if f.endswith(('.xlsx', '.xls', '.xlsb')) and not f.startswith('~$')
    ]
    excel_files.extend((f, folder) for f in main_files)
    archive_dir = os.path.join(folder, 'архив')
    if os.path.isdir(archive_dir):
        archive_files = [
            f for f in os.listdir(archive_dir)
            if f.endswith(('.xlsx', '.xls', '.xlsb')) and not f.startswith('~$')
        ]
        excel_files.extend((f, archive_dir) for f in archive_files)
    return excel_files


def _pick_latest_file(excel_files):
    """Самый новый файл по дате в имени, при равенстве приоритет .xlsx, затем .xls, затем .xlsb."""
    file_dates = []
    for file_name, file_dir in excel_files:
        print(f"Проверка файла: {file_name}")
        file_date = get_date_from_filename(file_name)
        file_path = os.path.join(file_dir, file_name)
        if not file_date:
            if os.path.exists(file_path):
                file_date = datetime.fromtimestamp(os.path.getmtime(file_path))
                print(
                    "  Дата в имени не найдена, используем дату модификации: "
                    f"{file_date.strftime('%d.%m.%Y %H:%M:%S')}"
                )
            else:
                print(f"  ⚠️ Файл не найден: {file_path}")
                continue
        print(f"  Используемая дата: {file_date.strftime('%d.%m.%Y')}")
        if file_name.endswith('.xlsx'):
            priority = 0
        elif file_name.endswith('.xls'):
            priority = 1
        else:
            priority = 2
        file_dates.append((file_name, file_dir, file_date, priority))
    file_dates.sort(key=lambda x: (-x[2].timestamp(), x[3]))
    return file_dates


def _read_excel(file_path):
    if file_path.endswith('.xlsb'):
        import pyxlsb
        data = []
        with pyxlsb.open_workbook(file_path) as wb:
            with wb.get_sheet(1) as sheet:
                for row in sheet.rows():
                    data.append([item.v for item in row])
        if not data:
            raise Exception("Файл пустой или не содержит данных")
        return pd.DataFrame(data[1:], columns=data[0])

    engines = [None, 'openpyxl', 'xlrd']
    last_error = None
    for engine in engines:
        try:
            if engine:
                return pd.read_excel(file_path, engine=engine)
            return pd.read_excel(file_path)
        except Exception as exc:
            last_error = exc
            print(f"❌ Ошибка с движком {engine or 'default'}: {exc}")
    raise Exception(f"Не удалось прочитать файл: {last_error}")


def _sql_cell(value):
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except TypeError:
        pass
    return value


def _prepare_frame(df):
    print(f"Оригинальные названия столбцов: {df.columns.tolist()}")
    df.columns = [_clean_for_sql(col) for col in df.columns]
    print(f"Названия столбцов после минимальной очистки: {df.columns.tolist()}")

    df['Дата_загрузки'] = datetime.now().strftime('%Y-%m-%d')
    df['Источник'] = LOGS_LNK_SOURCE_NORREXIM
    print(f"Добавлен столбец 'Источник' = {LOGS_LNK_SOURCE_NORREXIM}.")

    for col in df.columns:
        if isinstance(col, str) and col.startswith('Дата_'):
            df[col] = df[col].apply(normalize_logs_lnk_date)
        else:
            df[col] = df[col].apply(clean_value)

    if 'ВИК' in df.columns:
        df['_Номер_заключения_ВИК'] = df['ВИК'].astype(str).str.findall(r'\d+').str.join('')
        print("✅ Добавлен столбец '_Номер_заключения_ВИК'")
    if 'РК' in df.columns:
        df['_Номер_заключения_РК'] = df['РК'].astype(str).str.findall(r'\d+').str.join('')
        print("✅ Добавлен столбец '_Номер_заключения_РК'")
    return df


def _normalize_norrexim_statuses(cursor):
    """Та же нормализация статусов, что у журнала НГС, только для строк Норрексим."""
    mapping = {key.casefold(): value for key, value in STATUS_MAPPING.items()}
    for status_col, source_col in (('Статус_ВИК', 'ВИК'), ('Статус_РК', 'РК')):
        cursor.execute(f'PRAGMA table_info(logs_lnk)')
        columns = {row[1] for row in cursor.fetchall()}
        if status_col not in columns or source_col not in columns:
            continue
        _execute_write_with_retry(
            cursor,
            f'''
            UPDATE logs_lnk
            SET "{status_col}" = "{source_col}"
            WHERE "Источник" = ?
              AND ("{status_col}" IS NULL OR "{status_col}" = '' OR "{status_col}" = 'NULL')
              AND ("{source_col}" IS NOT NULL AND "{source_col}" != '' AND "{source_col}" != 'NULL')
            ''',
            (LOGS_LNK_SOURCE_NORREXIM,),
        )
        cursor.execute(
            f'''
            SELECT DISTINCT "{status_col}"
            FROM logs_lnk
            WHERE "Источник" = ?
              AND "{status_col}" IS NOT NULL AND "{status_col}" != '' AND "{status_col}" != 'NULL'
            ''',
            (LOGS_LNK_SOURCE_NORREXIM,),
        )
        for (old_status,) in cursor.fetchall():
            if not isinstance(old_status, str):
                continue
            new_status = mapping.get(old_status.strip().casefold())
            if not new_status or old_status == new_status:
                continue
            _execute_write_with_retry(
                cursor,
                f'UPDATE logs_lnk SET "{status_col}" = ? WHERE "Источник" = ? AND "{status_col}" = ?',
                (new_status, LOGS_LNK_SOURCE_NORREXIM, old_status),
            )
            print(f"✅ Норрексим '{old_status}' → '{new_status}' в {status_col}: {cursor.rowcount}")


def load_norrexim_into_logs_lnk(db_path=None):
    """Добавляет последний журнал Норрексим в существующую logs_lnk. Чужие строки не меняет."""
    actual_db_path = db_path or _resolve_db_path()
    folder = _resolve_norrexim_folder()
    print(f"Путь к базе данных: {actual_db_path}")
    print(f"Путь к журналу НГС Норрексим: {folder}")

    if not actual_db_path:
        print("❌ Ошибка: не удалось определить путь к базе данных.")
        return False
    if not folder or not os.path.isdir(folder):
        print(f"❌ Каталог журнала Норрексим не найден: {folder}")
        return False

    excel_files = _collect_excel_files(folder)
    print(f"\nНайдено Excel-файлов: {len(excel_files)}")
    file_dates = _pick_latest_file(excel_files)
    if not file_dates:
        print("\n❌ Не найдено файлов журнала Норрексим.")
        return False

    latest_file, latest_dir, latest_date, _priority = file_dates[0]
    file_path = os.path.join(latest_dir, latest_file)
    print(f"\nВыбран самый последний файл: {latest_file}")
    print(f"Дата в имени файла: {latest_date.strftime('%d.%m.%Y')}")

    try:
        df = _read_excel(file_path)
    except Exception as exc:
        print(f"❌ Не удалось прочитать журнал Норрексим: {exc}")
        return False
    print(f"✅ Прочитано строк: {len(df)}")
    if df is None or len(df) == 0:
        print("❌ Журнал Норрексим пустой.")
        return False

    df = _prepare_frame(df)

    conn = _create_sqlite_connection(actual_db_path)
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='logs_lnk'")
        if not cursor.fetchone():
            print("❌ Нет таблицы logs_lnk. Сначала загрузите журнал НГС.")
            return False

        cursor.execute('PRAGMA table_info(logs_lnk)')
        existing = [row[1] for row in cursor.fetchall()]
        existing_set = set(existing)
        for col in df.columns:
            if col not in existing_set and col != 'id':
                _execute_write_with_retry(cursor, f'ALTER TABLE logs_lnk ADD COLUMN "{col}" TEXT')
                existing.append(col)
                existing_set.add(col)

        _execute_write_with_retry(
            cursor,
            'DELETE FROM logs_lnk WHERE "Источник" = ?',
            (LOGS_LNK_SOURCE_NORREXIM,),
        )
        print(f"Удалено прежних строк Норрексим: {cursor.rowcount}")

        insert_cols = [col for col in df.columns if col in existing_set and col != 'id']
        quoted = ', '.join(f'"{col}"' for col in insert_cols)
        placeholders = ', '.join('?' for _ in insert_cols)
        sql = f'INSERT INTO logs_lnk ({quoted}) VALUES ({placeholders})'
        rows = [
            tuple(_sql_cell(value) for value in row)
            for row in df[insert_cols].itertuples(index=False, name=None)
        ]
        _execute_write_with_retry(cursor, sql, rows, many=True)
        _normalize_norrexim_statuses(cursor)
        conn.commit()
        print(f"✅ В logs_lnk добавлено строк журнала Норрексим: {len(rows)}")
        return True
    except Exception as exc:
        conn.rollback()
        print(f"❌ Ошибка загрузки журнала Норрексим: {exc}")
        return False
    finally:
        conn.close()


def run_script():
    load_norrexim_into_logs_lnk()


def main():
    return load_norrexim_into_logs_lnk()


if __name__ == '__main__':
    sys.exit(0 if main() else 1)
