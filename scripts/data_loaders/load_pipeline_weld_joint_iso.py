import os
import re
import sys
import sqlite3
from datetime import datetime
import logging

import pandas as pd

# Импортируем утилиты
try:
    # Пробуем относительный импорт (для запуска через web-приложение)
    from ..utilities.db_utils import get_database_connection
    from ..utilities.path_utils import get_log_path
except ImportError:
    # Если не работает, используем абсолютный импорт (для прямого запуска)
    current_dir = os.path.dirname(os.path.abspath(__file__))
    utilities_dir = os.path.join(os.path.dirname(current_dir), 'utilities')
    if utilities_dir not in sys.path:
        sys.path.insert(0, utilities_dir)

    from db_utils import get_database_connection
    from path_utils import get_log_path


# Настройка логирования
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(get_log_path('load_pipeline_weld_joint_iso'), encoding='utf-8'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger('m_kran.pipeline_weld_joint_iso')
logger.setLevel(logging.INFO)

NORREXIM_JOURNAL_FOLDER = (
    r"D:\МК_Кран\МК_Кран_Кингесеп\НОРРЕКСИМ\ЛНК_Норрексим\НГС\Журнал_НК_Норрексим"
)
NK_SHEET = "Лист1"
NK_REQUIRED_COLUMNS = (
    "Титул",
    "Чертеж",
    "Линия",
    "Номер стыка",
    "Статус РК",
    "app_row_id",
    "РК",
    "Номер заключения",
)
STATUS_CUT = "вырезать"
STATUS_REPAIR = "ремонт"
STATUSES_WITHOUT_DERIVATIVE = ("", "годен", "пересвет", "предмет в трубе")
STAMP_RE = re.compile(
    r"(?<!\d)(\d{2})\.(\d{2})\.(\d{4})[ _](\d{2})_(\d{2})_(\d{2})\.(\d{3})\s*UTC",
    re.IGNORECASE,
)


def normalize_line_number(line):
    """Нормализация номера линии (087-SSB-00600 -> 087-SSB-600), как в синхронизации с wl_china."""
    if line is None:
        return ''
    text = str(line).strip()
    if not text or text.lower() in ('nan', 'none', 'nat'):
        return ''
    parts = text.split('-')
    if parts and parts[-1].isdigit():
        parts[-1] = str(int(parts[-1]))
    return '-'.join(parts)


def clean_text(value):
    if value is None:
        return ''
    try:
        if pd.isna(value):
            return ''
    except TypeError:
        pass
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value).strip()
    if text.lower() in ('nan', 'none', 'nat'):
        return ''
    if re.fullmatch(r"\d+\.0+", text):
        return text[:-2]
    return text


def canonical_iso(value):
    """Опечатка CCC-NAG- в номере чертежа приводится к GCC-NAG- до сравнения и вставки."""
    text = clean_text(value)
    if text.startswith('CCC-NAG-'):
        return 'GCC-NAG-' + text[len('CCC-NAG-'):]
    return text


def joint_key(iso, joint, line):
    return (canonical_iso(iso), clean_text(joint), normalize_line_number(line))


def open_connection(db_path=None):
    if db_path:
        return sqlite3.connect(db_path, timeout=30)
    return get_database_connection()


def stamp_from_filename(filename):
    """Метка ДД.ММ.ГГГГ ЧЧ_ММ_СС.мс UTC из имени. Дату изменения файла не использует."""
    match = STAMP_RE.search(os.path.basename(filename))
    if not match:
        return None
    day, month, year, hour, minute, second, millisecond = match.groups()
    try:
        return datetime(
            int(year),
            int(month),
            int(day),
            int(hour),
            int(minute),
            int(second),
            int(millisecond) * 1000,
        )
    except ValueError:
        return None


def joint_forms(raw_joint):
    """
    Варианты номера для сопоставления с реестром.

    Проверка по рабочей базе: форма с префиксом S/F в реестре не встречается,
    совпадает номер без одного префикса (F36 = 36, F1A = 1A). Ведущие нули
    после префикса тоже не хранятся отдельно (S07 = 7), случаев с обоими
    написаниями нет. Буквенный хвост (A, R, RW) сохраняется.
    Дефис в F-18 — то же написание, что F18.
    """
    original = clean_text(raw_joint)
    compact = original.replace(" ", "").replace("-", "")
    stripped = compact
    if len(compact) >= 2 and compact[0].upper() in ("S", "F") and compact[1].isdigit():
        stripped = compact[1:]
    match = re.fullmatch(r"(\d+)(.*)", stripped)
    if match:
        canonical = str(int(match.group(1))) + match.group(2)
    else:
        canonical = stripped
    forms = []
    for item in (original, compact, stripped, canonical):
        if item and item not in forms:
            forms.append(item)
    return forms, canonical


def resolve_joint(raw_joint, existing_joints):
    """Возвращает (номер для ключа, неоднозначные пары)."""
    forms, canonical = joint_forms(raw_joint)
    if not canonical or not re.search(r"\d", canonical):
        return "", []
    hits = [form for form in forms if form in existing_joints]
    if len(hits) > 1:
        return "", hits
    if len(hits) == 1:
        return hits[0], []
    return canonical, []


STATUS_REPAIR_REQUESTS = {STATUS_REPAIR.casefold(), "рмо"}
STATUS_NEGATIVE = {"негоден", "не годен", "не годно"}
NK_DECISION_STATUSES = STATUS_REPAIR_REQUESTS | STATUS_NEGATIVE | {STATUS_CUT.casefold()}


def joint_branch(joint):
    # Do not turn existing category/tail labels into another physical joint.
    token = joint.strip().upper()
    if not re.fullmatch(r"[A-Z-]*\d+[A-Z0-9]*", token):
        return None
    match = re.fullmatch(r"(.+?)(RW\d*|R\d*)", token)
    if match:
        return match.groups()
    return token, ""


def cut_derivative(joint):
    parsed = joint_branch(joint)
    if not parsed:
        return None, "Не удалось разобрать номер стыка"
    base, suffix = parsed
    if re.search(r"RW\d*$", base):
        return None, "Вырезка после ремонта переваренного стыка: нужна сверка номера"
    if suffix == "RW2" or suffix not in ("", "R", "R2", "RW"):
        return None, "Не согласована нумерация после " + joint
    if suffix == "RW" or base.endswith("CW"):
        return base + "RW2", ""
    return base + "RW", ""


def repair_derivative(joint):
    parsed = joint_branch(joint)
    if not parsed:
        return None, "Не удалось разобрать номер стыка"
    base, suffix = parsed
    if suffix in ("R", "R2"):
        return cut_derivative(joint)
    if suffix:
        return None, "Ремонт после вырезки: нужна сверка номера"
    return base + "R", ""


DIAMETER_LIMIT_MM = 159.0


def outside_diameter_mm(value):
    t = clean_text(value).replace(",", ".").strip()
    match = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(?:мм|mm)?", t, re.IGNORECASE)
    if not match:
        return None
    n = float(match[1])
    return n if 0 < n < float("inf") else None


def diameter_disposition(joint, status, side1, side2):
    # This policy overrides only negative RT decisions, never an accepted or empty result.
    if status not in (STATUS_REPAIR_REQUESTS | STATUS_NEGATIVE):
        return status, ""
    parsed = joint_branch(joint)
    if parsed and parsed[1] in ("R", "R2"):
        return status, ""  # A new negative result after a completed repair already implies cut.
    a, b = outside_diameter_mm(side1), outside_diameter_mm(side2)
    if a is None or b is None:
        return status, "Отрицательный РК: не указан однозначный наружный диаметр обеих сторон в мм"
    sa, sb = a < DIAMETER_LIMIT_MM, b < DIAMETER_LIMIT_MM
    if sa != sb:
        return status, "Отрицательный РК: диаметры по разные стороны порога 159 мм; нужна сверка"
    if sa and sb:
        return STATUS_CUT.casefold(), ""
    return status, ""


def derivative_for_status(joint, status):
    status = clean_text(status).casefold()
    if status == STATUS_CUT.casefold():
        return cut_derivative(joint)
    if status in STATUS_REPAIR_REQUESTS:
        return repair_derivative(joint)
    parsed = joint_branch(joint)
    if status in STATUS_NEGATIVE and parsed and parsed[1] in ("R", "R2"):
        return cut_derivative(joint)
    return None, ""


def derivative_origin(joint, status):
    parsed = joint_branch(joint)
    if status == STATUS_CUT.casefold() or (parsed and parsed[1] in ("R", "R2")):
        return "nk_cut"
    return "nk_repair"


def create_pipeline_weld_joint_iso_table(db_path=None):
    """
    Создает таблицу pipeline_weld_joint_iso для хранения данных о номерации стыков по ISO
    """
    try:
        conn = open_connection(db_path)
        cursor = conn.cursor()

        logger.info("Подключение к базе данных успешно!")

        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='pipeline_weld_joint_iso'")
        table_exists = cursor.fetchone() is not None

        if not table_exists:
            cursor.execute('''
            CREATE TABLE pipeline_weld_joint_iso (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                "Титул" TEXT,
                "ISO" TEXT,
                "Линия" TEXT,
                "ключь_жср_смр" TEXT,
                "Линия2" TEXT,
                "стык" TEXT,
                "Код_удаления" TEXT,
                "лист" TEXT,
                "повтор" TEXT,
                "открыть" TEXT,
                "Дата_загрузки" TEXT
            )
            ''')
            conn.commit()
            logger.info("✅ Таблица pipeline_weld_joint_iso создана!")
        else:
            logger.info("ℹ️ Таблица pipeline_weld_joint_iso уже существует")

        conn.close()
        return True

    except Exception as e:
        logger.error(f"Ошибка при создании таблицы: {e}")
        import traceback
        logger.error(traceback.format_exc())
        return False


def fetch_existing(cursor):
    cursor.execute('SELECT "ISO", "стык", "Линия" FROM pipeline_weld_joint_iso')
    keys = set()
    by_place = {}
    for iso, joint, line in cursor.fetchall():
        iso_text = canonical_iso(iso)
        joint_text = clean_text(joint)
        line_key = normalize_line_number(line)
        keys.add((iso_text, joint_text, line_key))
        by_place.setdefault((iso_text, line_key), set()).add(joint_text)
    return keys, by_place


def empty_candidate(iso, line, joint):
    return {
        "titul": "",
        "iso": iso,
        "line": line,
        "joint": joint,
        "origins": set(),
    }


def remember_candidate(candidates, key, titul, iso, line, joint, origin, source_joint=""):
    current = candidates.get(key)
    if current is None:
        current = empty_candidate(iso, line, joint)
        current["source_joint"] = source_joint
        candidates[key] = current
    if not current["titul"] and titul:
        current["titul"] = titul
    if not current["line"] and line:
        current["line"] = line
    if source_joint and not current.get("source_joint"):
        current["source_joint"] = source_joint
    current["origins"].add(origin)
    return current


def collect_smr_candidates(cursor):
    cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='wl_report_smr'")
    if cursor.fetchone() is None:
        raise RuntimeError("Таблица wl_report_smr не найдена")

    cursor.execute('''
        SELECT "Титул", "ISO", "ЛИНИЯ", "_Номер_сварного_шва_без_S_F_"
        FROM wl_report_smr
    ''')
    source_rows = cursor.fetchall()
    candidates = {}
    skipped_empty = 0
    seen = set()
    for titul, iso, line, joint in source_rows:
        iso_text = canonical_iso(iso)
        joint_text = clean_text(joint)
        if not iso_text or not joint_text:
            skipped_empty += 1
            continue
        key = (iso_text, joint_text, normalize_line_number(line))
        if key in seen:
            current = candidates.get(key)
            titul_text = clean_text(titul)
            if current is not None and not current["titul"] and titul_text:
                current["titul"] = titul_text
            continue
        seen.add(key)
        remember_candidate(
            candidates,
            key,
            clean_text(titul),
            iso_text,
            clean_text(line),
            joint_text,
            "smr",
        )
    logger.info(f"📊 Прочитано строк wl_report_smr: {len(source_rows)}")
    logger.info(f"📊 Уникальных стыков в wl_report_smr с ISO и номером шва: {len(seen)}")
    logger.info(f"📊 Пропущено строк wl_report_smr без ISO или номера шва: {skipped_empty}")
    return candidates


def list_journal_files(folder):
    if not folder or not os.path.isdir(folder):
        return [], f"папка журнала НК недоступна: {folder}"
    found = []
    for name in os.listdir(folder):
        if not name.lower().endswith(".xlsx") or name.startswith("~$"):
            continue
        stamp = stamp_from_filename(name)
        if stamp is None:
            continue
        found.append((stamp, os.path.join(folder, name)))
    if not found:
        return [], "в папке нет xlsx с меткой ДД.ММ.ГГГГ ЧЧ_ММ_СС.мс UTC в имени"
    return found, ""


def select_latest_journal(folder):
    found, reason = list_journal_files(folder)
    if reason:
        return None, None, reason
    found.sort(key=lambda item: item[0], reverse=True)
    latest_stamp = found[0][0]
    latest = [item for item in found if item[0] == latest_stamp]
    if len(latest) > 1:
        names = ", ".join(os.path.basename(path) for _, path in latest)
        return None, None, f"два файла с одной максимальной меткой, более старый не используется: {names}"
    previous = found[1] if len(found) > 1 else None
    return found[0], previous, ""


def read_journal_sheet(path):
    try:
        frame = pd.read_excel(path, sheet_name=NK_SHEET)
    except Exception as exc:
        return None, f"файл не открывается ({os.path.basename(path)}): {exc}"
    missing = [name for name in NK_REQUIRED_COLUMNS if name not in frame.columns]
    if missing:
        return None, f"в {os.path.basename(path)} нет столбцов: {', '.join(missing)}"
    return frame, ""


def journal_events(frame):
    events = {}
    duplicates = []
    for index, row in frame.iterrows():
        app_id = clean_text(row.get("app_row_id"))
        if not app_id:
            continue
        forms, canonical = joint_forms(row.get("Номер стыка"))
        event = {
            "row": int(index) + 2,
            "iso": canonical_iso(row.get("Чертеж")),
            "joint": canonical,
            "line": normalize_line_number(row.get("Линия")),
            "status": clean_text(row.get("Статус РК")).casefold(),
            "rk": clean_text(row.get("РК")),
            "conclusion": clean_text(row.get("Номер заключения")),
            "raw_joint": clean_text(row.get("Номер стыка")),
        }
        if app_id in events:
            duplicates.append(app_id)
        else:
            events[app_id] = event
    return events, duplicates


from contextlib import closing
from pathlib import Path

STATE_TABLE = "nk_joint_work"
PLANNED = "Запланирован"
DONE = "Выполнен"


def parse_work_day(value):
    if isinstance(value, datetime):
        return value.date().isoformat() if not pd.isna(value) else ""
    value = clean_text(value)
    for form in ("%Y-%m-%d", "%d.%m.%Y", "%Y-%m-%d %H:%M:%S", "%d.%m.%Y %H:%M:%S"):
        try:
            return datetime.strptime(value, form).date().isoformat()
        except ValueError:
            continue
    return ""


def work_key(iso, joint, line):
    return canonical_iso(iso), joint_forms(joint)[1].upper(), normalize_line_number(line)


def has_table(cursor, table):
    return cursor.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone() is not None


def collect_performed(cursor):
    if not has_table(cursor, "wl_report_smr"):
        return {}
    columns = {r[1] for r in cursor.execute("PRAGMA table_info(wl_report_smr)")}
    if "Дата_сварки" not in columns:
        return {}
    found = {}
    for iso, joint, line, value in cursor.execute(
        'SELECT "ISO","_Номер_сварного_шва_без_S_F_","ЛИНИЯ","Дата_сварки" FROM wl_report_smr'
    ):
        day = parse_work_day(value)
        key = work_key(iso, joint, line)
        if day and key[0] and key[1] and key[2] and day <= datetime.today().date().isoformat():
            found.setdefault(key, set()).add(day)
    return found


def create_work_state(conn):
    conn.execute('''
        CREATE TABLE IF NOT EXISTS nk_joint_work (
            registry_id INTEGER PRIMARY KEY,
            source_joint TEXT NOT NULL,
            operation TEXT NOT NULL CHECK(operation IN ('nk_cut','nk_repair')),
            state TEXT NOT NULL CHECK(state IN ('Запланирован','Выполнен')),
            source_file TEXT NOT NULL,
            source_row INTEGER NOT NULL,
            app_row_id TEXT NOT NULL,
            rk_control_day TEXT NOT NULL,
            performed_day TEXT,
            confirmed_by TEXT,
            FOREIGN KEY(registry_id) REFERENCES pipeline_weld_joint_iso(id) ON DELETE CASCADE
        )
    ''')


def work_states(cursor):
    if not has_table(cursor, STATE_TABLE):
        return {}
    return {ident:(state, performed, control) for ident, state, performed, control in cursor.execute(
        "SELECT registry_id,state,performed_day,rk_control_day FROM nk_joint_work"
    )}


def known_work(cursor):
    if not has_table(cursor, STATE_TABLE):
        return {}
    found = {}
    for iso, number, line, performed in cursor.execute('''
        SELECT p."ISO",p."стык",p."Линия",w.performed_day
        FROM nk_joint_work w JOIN pipeline_weld_joint_iso p ON p.id=w.registry_id
        WHERE w.state=?
    ''', (DONE,)):
        key = work_key(iso, number, line)
        if performed:
            found.setdefault(key, set()).add(performed)
    return found


def completed_plans(cursor, facts):
    if not has_table(cursor, STATE_TABLE):
        return []
    result = []
    for ident, iso, joint, line, lower in cursor.execute('''
        SELECT w.registry_id,p."ISO",p."стык",p."Линия",w.rk_control_day
        FROM nk_joint_work w JOIN pipeline_weld_joint_iso p ON p.id=w.registry_id
        WHERE w.state=?
    ''', (PLANNED,)):
        dates = {d for d in facts.get(work_key(iso,joint,line), set()) if not lower or d>=lower}
        if len(dates)==1:
            result.append((ident, next(iter(dates))))
    return result


def confirm_nk_work(db_path, registry_id, performed_on, confirmed_by):
    day = parse_work_day(performed_on)
    who = clean_text(confirmed_by)
    if not db_path or not day or not who or day>datetime.today().date().isoformat():
        raise ValueError("Укажите базу, дату выполнения и ответственного")
    with closing(open_connection(db_path)) as conn, conn:
        conn.execute("BEGIN IMMEDIATE")
        if not has_table(conn.cursor(), STATE_TABLE):
            return False
        return conn.execute('''
            UPDATE nk_joint_work SET state=?,performed_day=?,confirmed_by=?
            WHERE registry_id=? AND state=?
            AND EXISTS (SELECT 1 FROM pipeline_weld_joint_iso p WHERE p.id=nk_joint_work.registry_id)
            AND (rk_control_day='' OR rk_control_day<=?)
        ''', (DONE,day,who,registry_id,PLANNED,day)).rowcount==1


def f_s_category(value):
    m=re.match(r"^\s*([FS])[\s-]*\d", clean_text(value), re.IGNORECASE)
    return m[1].upper() if m else ""


def register_plans(conn, plans):
    count=0
    for item in plans:
        detail=item.get("work_detail")
        if not detail:
            continue
        ident=conn.execute('''
            SELECT id FROM pipeline_weld_joint_iso
            WHERE "ISO"=? AND "Линия"=? AND "стык"=?
        ''',(item["iso"],item["line"],item["joint"])).fetchall()
        if len(ident)!=1:
            raise RuntimeError("Невозможно однозначно связать запланированный стык с реестром")
        conn.execute('''
            INSERT INTO nk_joint_work
            (registry_id,source_joint,operation,state,source_file,source_row,app_row_id,rk_control_day)
            VALUES (?,?,?,?,?,?,?,?)
        ''',(ident[0][0],item["source_joint"],detail["operation"],PLANNED,
             detail["file"],detail["row"],detail["app_row_id"],detail["control_day"]))
        count+=1
    return count



def collect_nk_candidates(folder, existing_by_place, performed):
    """
    Кандидаты из последнего журнала НК: исходный номер и производный по Статус РК.
    При любой проблеме файла этап пропускается, исключение наружу не летит.
    """
    report = {
        "skipped": "",
        "file": "",
        "previous_file": "",
        "conflicts": [],
        "identifier_changes": [],
        "unknown_statuses": {},
        "skipped_rows": 0,
    }
    latest, previous, reason = select_latest_journal(folder)
    if reason:
        report["skipped"] = reason
        return {}, report

    latest_stamp, latest_path = latest
    frame, read_error = read_journal_sheet(latest_path)
    if read_error:
        report["skipped"] = read_error
        return {}, report

    report["file"] = os.path.basename(latest_path)
    logger.info(
        f"📄 Журнал НК: {report['file']} "
        f"({latest_stamp.strftime('%d.%m.%Y %H:%M:%S.%f')[:-3]} UTC)"
    )

    previous_events = {}
    if previous is not None:
        previous_frame, previous_error = read_journal_sheet(previous[1])
        report["previous_file"] = os.path.basename(previous[1])
        if previous_error:
            logger.info(
                "ℹ️ Сравнение с предыдущей выгрузкой пропущено, "
                f"данные из неё не берутся: {previous_error}"
            )
        else:
            previous_events, _duplicates = journal_events(previous_frame)

    candidates = {}
    derivative_requests = {}
    by_incoming = {}
    for _, incoming in frame.iterrows():
        raw = incoming.get("Номер стыка")
        category = f_s_category(raw)
        if category:
            ik = work_key(incoming.get("Чертеж"),raw,incoming.get("Линия"))
            by_incoming.setdefault(ik,set()).add(category)
    app_ids = frame["app_row_id"].map(clean_text)
    duplicate_ids = set(app_ids[app_ids.duplicated(keep=False)]) - {""}
    for index, row in frame.iterrows():
        excel_row = int(index) + 2
        iso = canonical_iso(row.get("Чертеж"))
        line_original = clean_text(row.get("Линия"))
        line_key = normalize_line_number(line_original)
        raw_joint = clean_text(row.get("Номер стыка"))
        status = clean_text(row.get("Статус РК")).casefold()
        titul = clean_text(row.get("Титул"))
        app_id = clean_text(row.get("app_row_id"))
        if not iso or not raw_joint:
            report["skipped_rows"] += 1
            continue

        _forms, canonical_joint = joint_forms(raw_joint)
        existing_joints = existing_by_place.get((iso, line_key), set())
        joint, ambiguous = resolve_joint(raw_joint, existing_joints)
        detail = {
            "file": report["file"],
            "row": excel_row,
            "iso": iso,
            "line": line_original,
            "joint": raw_joint,
            "status": status,
            "app_row_id": app_id,
        }
        anchor = work_key(iso,raw_joint,line_original)
        if len(by_incoming.get(anchor, set())) > 1:
            detail["reason"] = "В журнале одновременно F и S для одного номера; нужна сверка"
            report["conflicts"].append(detail)
            continue
        if ambiguous:
            detail["reason"] = f"неоднозначный номер: в реестре одновременно {', '.join(ambiguous)}"
            report["conflicts"].append(detail)
            continue
        if not joint:
            report["skipped_rows"] += 1
            continue

        source_key = (iso, joint, line_key)
        remember_candidate(candidates, source_key, titul, iso, line_original, joint, "nk_original")

        blocked_reason = "Повторяющийся app_row_id; нужна сверка" if app_id in duplicate_ids else ""
        previous_event = previous_events.get(app_id) if app_id else None
        if previous_event:
            same_identity = (
                previous_event["iso"] == iso
                and previous_event["joint"] == canonical_joint
                and previous_event["line"] == line_key
            )
            if not same_identity:
                blocked_reason = (
                    "тот же app_row_id сменил стык "
                    f"({previous_event['joint']} -> {joint})"
                )
            elif (
                previous_event["status"]
                and status
                and previous_event["status"] != status
            ):
                blocked_reason = (
                    "тот же app_row_id сменил исход "
                    f"({previous_event['status']} -> {status})"
                )
            if previous_event["rk"] != clean_text(row.get("РК")) or (
                previous_event["conclusion"] != clean_text(row.get("Номер заключения"))
            ):
                change = dict(detail)
                change["reason"] = (
                    "изменился идентификатор РК или заключения при app_row_id "
                    f"{app_id}; новый ремонт или вырез из-за этого не создаётся"
                )
                report["identifier_changes"].append(change)

        if blocked_reason:
            blocked = dict(detail)
            blocked["reason"] = blocked_reason
            report["conflicts"].append(blocked)

        if status in STATUSES_WITHOUT_DERIVATIVE:
            continue
        if status not in NK_DECISION_STATUSES:
            report["unknown_statuses"][status] = report["unknown_statuses"].get(status, 0) + 1
            continue

        decision, diameter_gap = diameter_disposition(
            joint,status,row.get("Диаметр 1"),row.get("Диаметр 2")
        )
        derived, rule_gap = derivative_for_status(joint,decision)
        rule_gap = diameter_gap or rule_gap
        if decision != status:
            detail["diameter_override"] = True
            # Do not silently add a cut plan alongside a repair already in the register.
            if any(work_key(iso,j,line_original)[1] == work_key(iso,joint+"R",line_original)[1]
                   for j in existing_joints) and not any(
                       work_key(iso,j,line_original)[1] == work_key(iso,derived,line_original)[1]
                       for j in existing_joints):
                rule_gap = "Обнаружен существующий номер ремонта; перед добавлением вырезки нужна сверка"
        control_day = parse_work_day(row.get("Дата контроля РК"))
        detail["control_day"] = control_day
        branch = joint_branch(joint)
        if derived and branch and branch[1] in ("R","R2","RW"):
            dates = performed.get(anchor,set())
            if not (len(dates)==1 and control_day and next(iter(dates))<control_day and app_id
                    and (clean_text(row.get("РК")) or clean_text(row.get("Номер заключения")))):
                rule_gap = "Повторное решение: нет однозначного выполнения до новой даты РК"
        request = derivative_requests.setdefault(
            source_key,
            {
                "statuses": set(),
                "blocked": "",
                "derived": {},
                "detail": detail,
                "titul": titul,
                "iso": iso,
                "line": line_original,
            },
        )
        request["statuses"].add(decision)
        if not request["titul"] and titul:
            request["titul"] = titul
        if blocked_reason and not request["blocked"]:
            request["blocked"] = blocked_reason
        if rule_gap:
            gap = dict(detail)
            gap["reason"] = rule_gap
            report["conflicts"].append(gap)
            request["blocked"] = request["blocked"] or rule_gap
        elif derived:
            request["derived"][decision] = (derived, dict(detail))

    for source_key, request in derivative_requests.items():
        if STATUS_CUT in request["statuses"] and STATUS_REPAIR in request["statuses"]:
            conflict = dict(request["detail"])
            conflict["reason"] = "противоречивые решения Вырезать и Ремонт по одному шву"
            report["conflicts"].append(conflict)
            continue
        if request["blocked"]:
            continue
        for status, (derived, event_detail) in request["derived"].items():
            origin = derivative_origin(source_key[1], status)
            derived_key = (request["iso"], derived, normalize_line_number(request["line"]))
            ckey = work_key(request["iso"],derived,request["line"])
            joins = existing_by_place.get((ckey[0],ckey[2]),set())
            aliases = {j for j in joins if work_key(ckey[0],j,ckey[2])==ckey}
            if len(aliases) > 1:
                event_detail["reason"] = "Несколько написаний производного номера уже есть в реестре"
                report["conflicts"].append(event_detail)
                continue
            if aliases:
                derived_key = (ckey[0],next(iter(aliases)),ckey[2])
                derived = derived_key[1]
            entry = remember_candidate(
                candidates,
                derived_key,
                request["titul"],
                request["iso"],
                request["line"],
                derived,
                origin,
                source_joint=source_key[1],
            )
            event_detail["operation"] = origin
            entry.setdefault("work_detail",event_detail)
    return candidates, report


def merge_candidates(smr_candidates, nk_candidates):
    merged = {}
    for source in (smr_candidates, nk_candidates):
        for key, candidate in source.items():
            current = merged.get(key)
            if current is None:
                merged[key] = {
                    "titul": candidate["titul"],
                    "iso": candidate["iso"],
                    "line": candidate["line"],
                    "joint": candidate["joint"],
                    "origins": set(candidate["origins"]),
                    "source_joint": candidate.get("source_joint", ""),
                    "work_detail": candidate.get("work_detail"),
                }
                continue
            if not current["titul"] and candidate["titul"]:
                current["titul"] = candidate["titul"]
            if not current["line"] and candidate["line"]:
                current["line"] = candidate["line"]
            if candidate.get("source_joint") and not current.get("source_joint"):
                current["source_joint"] = candidate["source_joint"]
            current["origins"].update(candidate["origins"])
            if not current.get("work_detail") and candidate.get("work_detail"):
                current["work_detail"] = candidate["work_detail"]
    return merged


def classify_origin(origins):
    if "nk_cut" in origins:
        return "cut"
    if "nk_repair" in origins:
        return "repair"
    if "nk_original" in origins:
        return "original"
    return "smr"


def plan_inserts(candidates, existing_keys):
    planned = []
    already = {"smr": 0, "original": 0, "cut": 0, "repair": 0}
    for key, candidate in candidates.items():
        kind = classify_origin(candidate["origins"])
        if key in existing_keys:
            already[kind] += 1
            continue
        planned.append(candidate)
    return planned, already


def log_nk_report(report, planned, already, existing_keys):
    if report.get("skipped"):
        logger.warning(f"этап НК пропущен: {report['skipped']}")
        return

    groups = {"smr": [], "original": [], "cut": [], "repair": []}
    for candidate in planned:
        groups[classify_origin(candidate["origins"])].append(candidate)

    logger.info(f"📊 Новые из wl_report_smr: {len(groups['smr'])}")
    logger.info(f"📊 Новые исходные стыки НК: {len(groups['original'])}")
    logger.info(f"📊 Новые вырезы: {len(groups['cut'])}")
    logger.info(f"📊 Новые ремонты: {len(groups['repair'])}")
    logger.info(
        "📊 Уже в реестре: "
        f"исходные НК {already['original']}, вырезы {already['cut']}, "
        f"ремонты {already['repair']}, wl_report_smr {already['smr']}"
    )
    only_derivative = []
    for item in groups["cut"] + groups["repair"]:
        source_joint = item.get("source_joint") or ""
        source_key = (item["iso"], source_joint, normalize_line_number(item["line"]))
        if source_joint and source_key in existing_keys and source_key != (
            item["iso"],
            item["joint"],
            normalize_line_number(item["line"]),
        ):
            only_derivative.append(item)
    if only_derivative:
        sample = only_derivative[0]
        logger.info(
            "📌 Пример: исходный стык уже в реестре, добавляется только производный "
            f"{sample['iso']} / {sample['line']} / {sample['source_joint']} -> {sample['joint']}"
        )
    conflicts = report.get("conflicts") or []
    logger.info(f"📊 Конфликты, без вставки нового номера: {len(conflicts)}")
    for item in conflicts[:10]:
        logger.info(
            "   конфликт "
            f"строка {item.get('row')}, ISO {item.get('iso')}, линия {item.get('line')}, "
            f"стык {item.get('joint')}, статус {item.get('status')}: {item.get('reason')}"
        )
    changes = report.get("identifier_changes") or []
    logger.info(
        f"📊 Изменения идентификатора РК или заключения без нового номера: {len(changes)}"
    )
    for item in changes[:5]:
        logger.info(
            "   идентификатор "
            f"строка {item.get('row')}, ISO {item.get('iso')}, стык {item.get('joint')}: "
            f"{item.get('reason')}"
        )
    unknown = report.get("unknown_statuses") or {}
    if unknown:
        logger.info(f"📊 Неизвестные статусы РК, производный номер не создаётся: {unknown}")


def insert_planned(conn, planned):
    if not planned:
        return 0
    current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
    rows = [
        (
            candidate["titul"],
            candidate["iso"],
            candidate["line"],
            "",
            "",
            candidate["joint"],
            "1",
            "",
            "",
            "",
            current_time,
        )
        for candidate in planned
    ]
    conn.executemany(
        '''
        INSERT INTO pipeline_weld_joint_iso
        ("Титул", "ISO", "Линия", "ключь_жср_смр", "Линия2", "стык",
         "Код_удаления", "лист", "повтор", "открыть", "Дата_загрузки")
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''',
        rows,
    )
    return len(rows)


def load_missing_joints(db_path=None, dry_run=False, journal_folder=None):
    folder = journal_folder or NORREXIM_JOURNAL_FOLDER
    conn = None
    try:
        if dry_run and db_path is not None:
            conn = sqlite3.connect(Path(db_path).resolve().as_uri()+"?mode=ro",uri=True,timeout=5)
        else:
            conn = open_connection(db_path)
        conn.isolation_level = None
        if not dry_run:
            conn.execute("BEGIN IMMEDIATE")
        cursor=conn.cursor()
        existing_keys, existing_by_place = fetch_existing(cursor)
        smr_candidates=collect_smr_candidates(cursor)
        facts=collect_performed(cursor)
        performed={k:set(v) for k,v in facts.items()}
        for k,v in known_work(cursor).items():
            performed.setdefault(k,set()).update(v)
        nk_candidates,nk_report=collect_nk_candidates(folder,existing_by_place,performed)
        merged=merge_candidates(smr_candidates,nk_candidates)
        planned, already=plan_inserts(merged,existing_keys)
        log_nk_report(nk_report,planned,already,existing_keys)
        info={"ok":True,"dry_run":dry_run,"inserted":0,"planned":planned,"already":already,
              "nk_report":nk_report,"work_planned":0,"work_completed":0}
        if dry_run:
            return info
        info["inserted"]=insert_planned(conn,planned)
        if any(x.get("work_detail") for x in planned):
            create_work_state(conn)
            info["work_planned"]=register_plans(conn,planned)
        completed=completed_plans(cursor,facts)
        if completed:
            conn.executemany(
                "UPDATE nk_joint_work SET state=?,performed_day=?,confirmed_by=? WHERE registry_id=? AND state=?",
                [(DONE,d,"wl_report_smr",i,PLANNED) for i,d in completed]
            )
        info["work_completed"]=len(completed)
        conn.commit()
        logger.info("Вставлено %d; запланировано %d; выполнено %d",
                    info["inserted"],info["work_planned"],info["work_completed"])
        return info
    except Exception as exc:
        if conn is not None:
            conn.rollback()
        logger.exception("Ошибка загрузки стыков")
        return {"ok":False,"dry_run":dry_run,"inserted":0,"error":str(exc)}
    finally:
        if conn is not None:
            conn.close()


def verify_data_loading(db_path=None):
    """
    Проверяет, что в таблице pipeline_weld_joint_iso есть строки
    """
    try:
        conn = open_connection(db_path)
        cursor = conn.cursor()

        cursor.execute("SELECT COUNT(*) FROM pipeline_weld_joint_iso")
        total_count = cursor.fetchone()[0]
        cursor.execute("SELECT * FROM pipeline_weld_joint_iso LIMIT 1")
        sample = cursor.fetchone()
        conn.close()

        if total_count > 0 and sample:
            logger.info(f"✓ Проверка успешна: в таблице {total_count} записей")
            return True

        logger.error("✗ Проверка не прошла: данные не загружены")
        return False

    except Exception as e:
        logger.error(f"Ошибка при проверке данных: {e}")
        return False


def main(dry_run=False, db_path=None, journal_folder=None, *, web_result=False):
    """Догружает недостающие стыки из wl_report_smr и последнего журнала НК."""
    logger.info("=" * 60)
    logger.info("Догрузка недостающих стыков в pipeline_weld_joint_iso")
    logger.info("Источники: wl_report_smr и последний журнал НК по метке в имени файла")
    logger.info("Существующие строки реестра не изменяются")
    if dry_run:
        logger.info("Режим dry-run: вставка не выполняется")
    logger.info("=" * 60)

    if not dry_run and not create_pipeline_weld_joint_iso_table(db_path):
        logger.error("Не удалось подготовить таблицу. Завершение работы.")
        return False

    result = load_missing_joints(
        db_path=db_path,
        dry_run=dry_run,
        journal_folder=journal_folder,
    )
    if not result.get("ok"):
        logger.error("Не удалось догрузить стыки. Завершение работы.")
        return False

    if not dry_run and not verify_data_loading(db_path):
        logger.error("Проверка загрузки не прошла.")
        return False

    logger.info("=" * 60)
    logger.info("Догрузка завершена успешно!")
    logger.info("=" * 60)
    if web_result:
        report = result["nk_report"]
        conflicts = len(report.get("conflicts") or [])
        summary = f"Добавлено {result['inserted']} · Конфликты {conflicts}"
        if report.get("skipped"):
            summary += " · Журнал НК пропущен"
        if report.get("unknown_statuses"):
            summary += " · Есть неизвестные статусы РК"
        return {
            "success": True,
            "has_notes": bool(conflicts or report.get("skipped") or report.get("unknown_statuses")),
            "summary": summary,
        }
    return True


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Догрузка недостающих стыков из wl_report_smr и журнала НК"
    )
    parser.add_argument(
        "--verify-only",
        action="store_true",
        help="Только проверка данных без загрузки",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Показать, что будет вставлено, без записи",
    )
    parser.add_argument(
        "--db",
        default=None,
        help="Путь к SQLite. По умолчанию рабочая база проекта",
    )
    parser.add_argument(
        "--journal-folder",
        default=None,
        help="Папка журнала НК. По умолчанию журнал НГС Норрексим",
    )
    parser.add_argument("--confirm-nk-work", type=int, metavar="REGISTRY_ID")
    parser.add_argument("--performed-on")
    parser.add_argument("--confirmed-by")
    args = parser.parse_args()

    if args.confirm_nk_work is not None:
        if args.dry_run or args.verify_only or not args.db or not args.performed_on or not args.confirmed_by:
            parser.error("Для подтверждения нужны --db, --performed-on и --confirmed-by; без --dry-run и --verify-only")
        changed=confirm_nk_work(args.db,args.confirm_nk_work,args.performed_on,args.confirmed_by)
        logger.info("Выполнение подтверждено" if changed else "Нет запланированной записи с указанным ID и допустимой датой")
        sys.exit(0 if changed else 1)

    if args.verify_only:
        logger.info("=" * 60)
        logger.info("ПРОВЕРКА ДАННЫХ В ТАБЛИЦЕ pipeline_weld_joint_iso")
        logger.info("=" * 60)
        if verify_data_loading(args.db):
            logger.info("✅ Проверка данных прошла успешно!")
            sys.exit(0)
        logger.error("❌ Проверка данных не прошла!")
        sys.exit(1)

    ok = main(dry_run=args.dry_run, db_path=args.db, journal_folder=args.journal_folder)
    sys.exit(0 if ok else 1)


def run_script():
    """Функция для запуска скрипта через GUI"""
    return main(web_result=True)


def run_script_force():
    """Совместимость со старым запуском: по-прежнему только вставка недостающих строк."""
    logger.info("Принудительная перезапись отключена: существующие строки не изменяются")
    main()
