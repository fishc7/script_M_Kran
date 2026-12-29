# -*- coding: utf-8 -*-
"""Чтение ФИО из Excel/CSV для таблицы ФИО_свар."""

import io
import re
from io import BytesIO

import pandas as pd


def fio_display(value):
    """Строка ФИО для записи в базу: без краевых и повторных пробелов."""
    if value is None:
        return ''
    try:
        if pd.isna(value):
            return ''
    except TypeError:
        pass
    text = str(value).replace('\xa0', ' ').replace('\u200b', '')
    text = re.sub(r'\s+', ' ', text).strip()
    if text.casefold() in ('nan', 'none', 'null', '-', '—'):
        return ''
    return text


def fio_key(value):
    """Ключ сравнения: без регистра, ё/е и лишних пробелов."""
    text = fio_display(value)
    if not text:
        return ''
    text = text.replace('ё', 'е').replace('Ё', 'Е')
    return text.casefold()


def _looks_like_name(text):
    return bool(re.search(r'[A-Za-zА-Яа-яЁё]', text or ''))


SINGLE_FIO_MESSAGE = 'В одной карточке укажите ФИО только одного сварщика.'
_FIO_WORD = r"[^\W\d_]+(?:[-‐‑’'][^\W\d_]+)*"
_PATRONYMIC = r"[а-яё]+(?:вич|вна|ична)"
_FULL_PAIR = re.compile(
    rf"{_FIO_WORD} {_FIO_WORD} {_PATRONYMIC} (?:и )?"
    rf"{_FIO_WORD} {_FIO_WORD} {_PATRONYMIC}", re.IGNORECASE
)
_INITIALLED = rf"{_FIO_WORD} [^\W\d_]\.\s*[^\W\d_]\."
_INITIALLED_PAIR = re.compile(rf"{_INITIALLED} (?:и )?{_INITIALLED}")


def is_combined_fio(raw, display):
    """Only flag clear pairs; don't enforce a three-word name format."""
    if not display:
        return False
    if re.search(r"[/\\／;|+]", display):
        return True
    # A comma or a line break within a single name is not enough to reject it.
    parts = re.split(r"[,，&\r\n]+|\s+и\s+", str(raw), flags=re.IGNORECASE)
    if sum(len(re.findall(_FIO_WORD, part)) >= 2 for part in parts) >= 2:
        return True
    return bool(_FULL_PAIR.fullmatch(display) or _INITIALLED_PAIR.fullmatch(display))


def _unique_column_names(df, header_row):
    seen = {}
    names = []
    for index, col in enumerate(list(df.columns)):
        if header_row is None:
            name = f'Столбец {index + 1}'
        else:
            name = fio_display(col)
            if not name or name.lower().startswith('unnamed'):
                name = f'Столбец {index + 1}'
        count = seen.get(name, 0) + 1
        seen[name] = count
        if count > 1:
            name = f'{name} ({count})'
        names.append(name)
    df.columns = names
    return df


def _read_csv(raw, header):
    text = None
    for encoding in ('utf-8-sig', 'cp1251', 'utf-8'):
        try:
            text = raw.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    if text is None:
        raise ValueError('Не удалось прочитать CSV: неизвестная кодировка')
    first_line = text.splitlines()[0] if text else ''
    separator = ';' if first_line.count(';') > first_line.count(',') else ','
    return pd.read_csv(io.StringIO(text), sep=separator, dtype=str, header=header)


def list_sheets(raw, filename):
    """Имена листов без чтения строк. Для CSV возвращает один лист «CSV»."""
    filename = filename or 'upload.xlsx'
    lower = filename.lower()
    if lower.endswith('.csv'):
        return ['CSV']
    engine = 'xlrd' if lower.endswith('.xls') and not lower.endswith('.xlsx') else None
    try:
        workbook = pd.ExcelFile(BytesIO(raw), engine=engine)
        sheets = list(workbook.sheet_names)
    except ImportError as error:
        if 'xlrd' in str(error).lower():
            raise ValueError('Файл .xls не читается. Сохраните его как .xlsx и загрузите снова.') from error
        raise ValueError(f'Не удалось прочитать файл: {error}') from error
    except Exception as error:
        raise ValueError('Не удалось прочитать файл. Подходят .xlsx, .xls и .csv.') from error
    if not sheets:
        raise ValueError('В файле нет листов')
    return sheets


def load_table(raw, filename, sheet_name=None, header_row=1):
    """
    Возвращает (dataframe, список листов, выбранный лист).
    header_row — номер строки с заголовками, начиная с 1. Его задаёт пользователь.
    """
    if header_row is None:
        raise ValueError('Укажите номер строки заголовков')
    filename = filename or 'upload.xlsx'
    lower = filename.lower()
    header = max(int(header_row) - 1, 0)

    try:
        if lower.endswith('.csv'):
            df = _read_csv(raw, header)
            sheet = 'CSV'
            sheets = [sheet]
        else:
            engine = 'xlrd' if lower.endswith('.xls') and not lower.endswith('.xlsx') else None
            workbook = pd.ExcelFile(BytesIO(raw), engine=engine)
            sheets = list(workbook.sheet_names)
            if not sheets:
                raise ValueError('В файле нет листов')
            if sheet_name and sheet_name not in sheets:
                raise ValueError(f'Лист «{sheet_name}» не найден')
            sheet = sheet_name if sheet_name in sheets else sheets[0]
            df = pd.read_excel(workbook, sheet_name=sheet, dtype=str, header=header)
    except ValueError:
        raise
    except ImportError as error:
        if 'xlrd' in str(error).lower():
            raise ValueError('Файл .xls не читается. Сохраните его как .xlsx и загрузите снова.') from error
        raise ValueError(f'Не удалось прочитать файл: {error}') from error
    except Exception as error:
        message = str(error)
        if 'out of bounds' in message.lower() or 'header' in message.lower():
            raise ValueError('В файле нет строки заголовков с таким номером.') from error
        raise ValueError('Не удалось прочитать файл. Подходят .xlsx, .xls и .csv.') from error

    df = _unique_column_names(df, header_row)
    return df, sheets, sheet


def column_preview(df, sample_size=3):
    columns = []
    for name in df.columns:
        samples = []
        for raw in df[name].tolist():
            text = fio_display(raw)
            if not text:
                continue
            samples.append(text[:80])
            if len(samples) >= sample_size:
                break
        columns.append({'name': str(name), 'samples': samples})
    return columns


def suggest_fio_column(columns):
    for column in columns:
        folded = column['name'].casefold().replace('ё', 'е')
        if 'фио' in folded or 'фамил' in folded or 'сварщ' in folded:
            return column['name']
    best_name = None
    best_score = -1
    for column in columns:
        score = sum(1 for sample in column['samples'] if len(sample.split(' ')) >= 2 and _looks_like_name(sample))
        if score > best_score:
            best_score = score
            best_name = column['name']
    return best_name


def collect_unique(df, excel_column, header_row=1):
    """Уникальные непустые ФИО из столбца в порядке файла."""
    if excel_column not in df.columns:
        raise ValueError('Выбранный столбец не найден на этом листе')
    values = []
    seen = set()
    empty = 0
    duplicates_in_file = 0
    combined_rows = []
    for row_number, raw in enumerate(df[excel_column].tolist(), start=header_row + 1):
        display = fio_display(raw)
        if is_combined_fio(raw, display):
            combined_rows.append(row_number)
            continue
        key = fio_key(display)
        if not key or not _looks_like_name(display):
            empty += 1
            continue
        if key in seen:
            duplicates_in_file += 1
            continue
        seen.add(key)
        values.append(display)
    if combined_rows:
        rows = ', '.join(map(str, combined_rows[:20]))
        more = f' (и ещё {len(combined_rows) - 20})' if len(combined_rows) > 20 else ''
        raise ValueError(
            f'В файле несколько ФИО в одной ячейке. Строки: {rows}{more}. '
            'Оставьте в каждой строке ФИО только одного сварщика. Файл не загружен.'
        )
    return values, {
        'rows': int(len(df.index)),
        'empty': empty,
        'duplicates_in_file': duplicates_in_file,
    }
