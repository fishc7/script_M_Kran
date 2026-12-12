import os
import sys
import sqlite3
from datetime import datetime
import logging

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
logger = logging.getLogger(__name__)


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
    text = str(value).strip()
    if text.lower() in ('nan', 'none', 'nat'):
        return ''
    return text


def canonical_iso(value):
    """Опечатка CCC-NAG- в номере чертежа приводится к GCC-NAG- до сравнения и вставки."""
    text = clean_text(value)
    if text.startswith('CCC-NAG-'):
        return 'GCC-NAG-' + text[len('CCC-NAG-'):]
    return text


def joint_key(iso, joint, line):
    return (canonical_iso(iso), clean_text(joint), normalize_line_number(line))


def create_pipeline_weld_joint_iso_table():
    """
    Создает таблицу pipeline_weld_joint_iso для хранения данных о номерации стыков по ISO
    """
    try:
        conn = get_database_connection()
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


def load_missing_from_wl_report_smr():
    """
    Вставляет в pipeline_weld_joint_iso стыки из wl_report_smr, которых ещё нет.

    Совпадение: ISO + номер шва без S/F + нормализованная линия.
    Уже лежащие строки не обновляются.
    """
    try:
        conn = get_database_connection()
        cursor = conn.cursor()

        cursor.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='wl_report_smr'")
        if cursor.fetchone() is None:
            logger.error("Таблица wl_report_smr не найдена")
            conn.close()
            return False

        cursor.execute('SELECT "ISO", "стык", "Линия" FROM pipeline_weld_joint_iso')
        existing = {joint_key(iso, joint, line) for iso, joint, line in cursor.fetchall()}
        logger.info(f"📊 В pipeline_weld_joint_iso уже {len(existing)} уникальных стыков")

        cursor.execute('''
            SELECT "Титул", "ISO", "ЛИНИЯ", "_Номер_сварного_шва_без_S_F_"
            FROM wl_report_smr
        ''')
        source_rows = cursor.fetchall()
        logger.info(f"📊 Прочитано строк wl_report_smr: {len(source_rows)}")

        candidates = {}
        skipped_empty = 0
        already_present = 0
        seen = set()

        for titul, iso, line, joint in source_rows:
            iso_text = canonical_iso(iso)
            joint_text = clean_text(joint)
            if not iso_text or not joint_text:
                skipped_empty += 1
                continue

            key = (iso_text, joint_text, normalize_line_number(line))
            titul_text = clean_text(titul)
            line_text = clean_text(line)

            if key in seen:
                current = candidates.get(key)
                if current is not None and not current[0] and titul_text:
                    candidates[key] = (titul_text, iso_text, line_text, joint_text)
                continue

            seen.add(key)
            if key in existing:
                already_present += 1
                continue
            candidates[key] = (titul_text, iso_text, line_text, joint_text)

        logger.info(f"📊 Уникальных стыков в wl_report_smr с ISO и номером шва: {len(seen)}")
        logger.info(f"📊 Уже есть в реестре: {already_present}")
        logger.info(f"📊 Пропущено без ISO или номера шва: {skipped_empty}")
        logger.info(f"📊 К вставке: {len(candidates)}")

        if not candidates:
            logger.info("ℹ️ Недостающих стыков нет. Существующие строки не изменялись.")
            conn.close()
            return True

        current_time = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        insert_data = [
            (
                titul,
                iso,
                line,
                '',
                '',
                joint,
                '1',
                '',
                '',
                '',
                current_time,
            )
            for titul, iso, line, joint in candidates.values()
        ]

        cursor.executemany('''
            INSERT INTO pipeline_weld_joint_iso
            ("Титул", "ISO", "Линия", "ключь_жср_смр", "Линия2", "стык",
             "Код_удаления", "лист", "повтор", "открыть", "Дата_загрузки")
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', insert_data)
        conn.commit()

        logger.info(f"✅ Вставлено {len(insert_data)} недостающих стыков из wl_report_smr")
        logger.info("📋 Примеры вставленных стыков:")
        for index, (titul, iso, line, joint) in enumerate(list(candidates.values())[:5], 1):
            logger.info(f"   {index}. Титул: {titul}, ISO: {iso}, линия: {line}, стык: {joint}")

        conn.close()
        return True

    except Exception as e:
        logger.error(f"Ошибка при догрузке из wl_report_smr: {e}")
        import traceback
        logger.error(traceback.format_exc())
        return False


def verify_data_loading():
    """
    Проверяет, что в таблице pipeline_weld_joint_iso есть строки
    """
    try:
        conn = get_database_connection()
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


def main():
    """Догружает в pipeline_weld_joint_iso недостающие стыки из wl_report_smr."""
    logger.info("=" * 60)
    logger.info("Догрузка недостающих стыков из wl_report_smr в pipeline_weld_joint_iso")
    logger.info("Существующие строки реестра не изменяются")
    logger.info("=" * 60)

    if not create_pipeline_weld_joint_iso_table():
        logger.error("Не удалось подготовить таблицу. Завершение работы.")
        return

    if not load_missing_from_wl_report_smr():
        logger.error("Не удалось догрузить данные из wl_report_smr. Завершение работы.")
        return

    if not verify_data_loading():
        logger.error("Проверка загрузки не прошла.")
        return

    logger.info("=" * 60)
    logger.info("Догрузка завершена успешно!")
    logger.info("=" * 60)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description='Догрузка недостающих стыков из wl_report_smr в pipeline_weld_joint_iso'
    )
    parser.add_argument(
        '--verify-only',
        action='store_true',
        help='Только проверка данных без загрузки',
    )
    args = parser.parse_args()

    if args.verify_only:
        logger.info("=" * 60)
        logger.info("ПРОВЕРКА ДАННЫХ В ТАБЛИЦЕ pipeline_weld_joint_iso")
        logger.info("=" * 60)
        if verify_data_loading():
            logger.info("✅ Проверка данных прошла успешно!")
        else:
            logger.error("❌ Проверка данных не прошла!")
        sys.exit(0)

    main()


def run_script():
    """Функция для запуска скрипта через GUI"""
    main()


def run_script_force():
    """Совместимость со старым запуском: по-прежнему только вставка недостающих строк."""
    logger.info("Принудительная перезапись отключена: существующие строки не изменяются")
    main()
