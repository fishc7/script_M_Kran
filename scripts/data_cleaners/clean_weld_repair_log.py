# -*- coding: utf-8 -*-
"""Проверка записей журнала ремонтов. Ничего не удаляет."""

from pathlib import Path
import importlib.util
import sqlite3
import os

# Этот файл может запускаться и напрямую, и через прямой импорт с кнопки ETL.
_spec = importlib.util.spec_from_file_location(
    "repair_reconciliation", Path(__file__).with_name("sync_weld_repair_log.py")
)
_reconcile = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_reconcile)


def get_db_connection():
    root = Path(os.environ.get("PROJECT_ROOT") or Path(__file__).resolve().parents[2])
    db = root / "database" / "BD_Kingisepp" / "M_Kran_Kingesepp.db"
    conn = sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    conn.row_factory = sqlite3.Row
    return conn


def clean_weld_repair_log(assume_yes=False):
    # Аргумент сохранён для старых маршрутов; даже с ним работает только сверка.
    conn = None
    try:
        conn = get_db_connection()
        report, _ = _reconcile.reconcile_repair_log(conn)
        _reconcile.print_repair_report(report)
        return True
    except Exception as exc:
        print(f"Ошибка сверки журнала ремонтов: {exc}")
        return False
    finally:
        if conn is not None:
            conn.close()


def run_script():
    return clean_weld_repair_log()


if __name__ == "__main__":
    raise SystemExit(0 if clean_weld_repair_log() else 1)

