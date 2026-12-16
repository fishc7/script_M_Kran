# -*- coding: utf-8 -*-
"""Проверки догрузки журнала НК на временной SQLite. Рабочую базу не открывает."""
import os
import sys
import sqlite3
import tempfile
import unittest

import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import load_pipeline_weld_joint_iso as loader


COLUMNS = [
    "Титул",
    "Чертеж",
    "Линия",
    "Номер стыка",
    "Статус РК",
    "app_row_id",
    "РК",
    "Номер заключения",
]


def write_journal(folder, stamp, rows):
    path = os.path.join(folder, f"Журнал {stamp}.xlsx")
    frame = pd.DataFrame(rows, columns=COLUMNS)
    frame.to_excel(path, sheet_name="Лист1", index=False)
    return path


def make_db():
    folder = tempfile.mkdtemp()
    db_path = os.path.join(folder, "test.db")
    loader.create_pipeline_weld_joint_iso_table(db_path)
    conn = sqlite3.connect(db_path)
    conn.execute(
        '''
        CREATE TABLE wl_report_smr (
            "Титул" TEXT,
            "ISO" TEXT,
            "ЛИНИЯ" TEXT,
            "_Номер_сварного_шва_без_S_F_" TEXT
        )
        '''
    )
    conn.commit()
    conn.close()
    return folder, db_path


def add_joint(db_path, iso, line, joint, titul="Т"):
    conn = sqlite3.connect(db_path)
    conn.execute(
        'INSERT INTO pipeline_weld_joint_iso ("Титул", "ISO", "Линия", "стык") VALUES (?, ?, ?, ?)',
        (titul, iso, line, joint),
    )
    conn.commit()
    conn.close()


def joints(db_path):
    conn = sqlite3.connect(db_path)
    rows = conn.execute('SELECT "стык" FROM pipeline_weld_joint_iso ORDER BY id').fetchall()
    conn.close()
    return [row[0] for row in rows]


def nk_row(joint, status, app_id="1", iso="GCC-NAG-1", line="084-SSB-0700", rk="RK", conclusion="C"):
    return ["12470-13", iso, line, joint, status, app_id, rk, conclusion]


class NkLoadTests(unittest.TestCase):
    def test_existing_original_inserts_only_derivative_then_second_run_is_empty(self):
        folder, db_path = make_db()
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "1")
        journal = tempfile.mkdtemp()
        write_journal(journal, "12.12.2026 11_53_28.000 UTC", [nk_row("F1", "Вырезать", "10")])

        first = loader.load_missing_joints(db_path, dry_run=True, journal_folder=journal)
        planned = [item["joint"] for item in first["planned"]]
        self.assertEqual(planned, ["1R"])
        self.assertNotIn("1", planned)

        applied = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual(applied["inserted"], 1)
        self.assertEqual(joints(db_path), ["1", "1R"])

        second = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual(second["inserted"], 0)
        self.assertEqual(joints(db_path), ["1", "1R"])

    def test_cut_and_repair_chain_does_not_rename_old_numbers(self):
        folder, db_path = make_db()
        journal = tempfile.mkdtemp()
        write_journal(
            journal,
            "12.12.2026 11_53_28.000 UTC",
            [
                nk_row("1", "Вырезать", "1"),
                nk_row("1R", "Вырезать", "2"),
                nk_row("1R1", "Вырезать", "3"),
                nk_row("2", "Ремонт", "4"),
                nk_row("2RW", "Ремонт", "5"),
                nk_row("2RW1", "Ремонт", "6"),
                nk_row("3", "Годен", "7"),
                nk_row("4", "Пересвет", "8"),
                nk_row("5", "Предмет в трубе", "9"),
                nk_row("6", "", "10"),
                nk_row("7", "Неизвестно", "11"),
            ],
        )
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        stored = joints(db_path)
        self.assertIn("1", stored)
        self.assertIn("1R", stored)
        self.assertIn("1R1", stored)
        self.assertIn("1R2", stored)
        self.assertIn("2", stored)
        self.assertIn("2RW", stored)
        self.assertIn("2RW1", stored)
        self.assertIn("2R", stored)
        self.assertNotIn("2RW2", stored)
        for plain in ("3", "4", "5", "6", "7"):
            self.assertIn(plain, stored)
        self.assertNotIn("3R", stored)
        self.assertNotIn("7R", stored)
        self.assertNotIn("7RW", stored)
        self.assertGreater(result["inserted"], 0)

    def test_existing_1r_does_not_create_1r1_without_decision_on_1r(self):
        folder, db_path = make_db()
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "1")
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "1R")
        journal = tempfile.mkdtemp()
        write_journal(journal, "12.12.2026 11_53_28.000 UTC", [nk_row("1", "Вырезать", "10")])
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual(result["inserted"], 0)
        self.assertEqual(joints(db_path), ["1", "1R"])

    def test_decision_on_1r_creates_1r1(self):
        folder, db_path = make_db()
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "1R")
        journal = tempfile.mkdtemp()
        write_journal(journal, "12.12.2026 11_53_28.000 UTC", [nk_row("1R", "Вырезать", "10")])
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual([item["joint"] for item in result["planned"]], ["1R1"])
        self.assertEqual(joints(db_path), ["1R", "1R1"])

    def test_repeat_repair_on_1rw1_does_not_duplicate_existing_1r(self):
        folder, db_path = make_db()
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "1")
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "1RW")
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "1RW1")
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "1R")
        journal = tempfile.mkdtemp()
        write_journal(journal, "12.12.2026 11_53_28.000 UTC", [nk_row("1RW1", "Ремонт", "10")])
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual(result["inserted"], 0)
        self.assertEqual(joints(db_path), ["1", "1RW", "1RW1", "1R"])

    def test_sf_and_leading_zero_match_existing_without_duplicate(self):
        folder, db_path = make_db()
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "36")
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "7")
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "18")
        journal = tempfile.mkdtemp()
        write_journal(
            journal,
            "12.12.2026 11_53_28.000 UTC",
            [
                nk_row("F36", "Годен", "1"),
                nk_row("S07", "Годен", "2"),
                nk_row("F-18", "Годен", "3"),
            ],
        )
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual(result["inserted"], 0)
        self.assertEqual(joints(db_path), ["36", "7", "18"])

    def test_ambiguous_padded_pair_is_not_inserted(self):
        folder, db_path = make_db()
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "7")
        add_joint(db_path, "GCC-NAG-1", "084-SSB-0700", "07")
        journal = tempfile.mkdtemp()
        write_journal(journal, "12.12.2026 11_53_28.000 UTC", [nk_row("S07", "Вырезать", "1")])
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual(result["inserted"], 0)
        self.assertTrue(result["nk_report"]["conflicts"])
        self.assertEqual(joints(db_path), ["7", "07"])

    def test_same_event_in_newer_file_does_not_raise_suffix(self):
        folder, db_path = make_db()
        journal = tempfile.mkdtemp()
        write_journal(journal, "01.12.2026 10_00_00.000 UTC", [nk_row("1", "Вырезать", "10", rk="RK-1")])
        first = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual(first["inserted"], 2)
        write_journal(
            journal,
            "02.12.2026 10_00_00.000 UTC",
            [nk_row("1", "Вырезать", "10", rk="RK-1", conclusion="C")],
        )
        second = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual(second["inserted"], 0)
        self.assertNotIn("1R1", joints(db_path))

    def test_changed_status_for_same_id_does_not_create_second_derivative(self):
        folder, db_path = make_db()
        journal = tempfile.mkdtemp()
        write_journal(journal, "01.12.2026 10_00_00.000 UTC", [nk_row("1", "Ремонт", "10")])
        loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        write_journal(journal, "02.12.2026 10_00_00.000 UTC", [nk_row("1", "Вырезать", "10")])
        second = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        stored = joints(db_path)
        self.assertIn("1RW", stored)
        self.assertNotIn("1R", stored)
        self.assertEqual(second["inserted"], 0)
        self.assertTrue(any("сменил исход" in item["reason"] for item in second["nk_report"]["conflicts"]))

    def test_contradictory_statuses_do_not_create_derivative(self):
        folder, db_path = make_db()
        journal = tempfile.mkdtemp()
        write_journal(
            journal,
            "12.12.2026 11_53_28.000 UTC",
            [
                nk_row("1", "Вырезать", "1"),
                nk_row("1", "Ремонт", "2"),
            ],
        )
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertEqual(joints(db_path), ["1"])
        self.assertTrue(result["nk_report"]["conflicts"])

    def test_missing_journal_keeps_smr_load(self):
        folder, db_path = make_db()
        conn = sqlite3.connect(db_path)
        conn.execute(
            '''
            INSERT INTO wl_report_smr ("Титул", "ISO", "ЛИНИЯ", "_Номер_сварного_шва_без_S_F_")
            VALUES ("Т", "GCC-NAG-1", "084-SSB-00600", "15")
            '''
        )
        conn.commit()
        conn.close()
        missing = os.path.join(folder, "no-such-journal")
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=missing)
        self.assertTrue(result["ok"])
        self.assertIn("недоступна", result["nk_report"]["skipped"])
        self.assertEqual(joints(db_path), ["15"])
        line = sqlite3.connect(db_path).execute('SELECT "Линия" FROM pipeline_weld_joint_iso').fetchone()[0]
        self.assertEqual(line, "084-SSB-00600")

    def test_duplicate_max_stamp_skips_nk_without_fallback(self):
        folder, db_path = make_db()
        journal = tempfile.mkdtemp()
        write_journal(journal, "01.12.2026 10_00_00.000 UTC", [nk_row("1", "Вырезать", "1")])
        write_journal(journal, "02.12.2026 10_00_00.000 UTC", [nk_row("9", "Вырезать", "2")])
        write_journal(journal, "02.12.2026 10_00_00.000 UTC", [nk_row("8", "Годен", "3")])
        # Второй файл с той же меткой перезаписывает имя. Сделаем два разных имени с одной меткой.
        os.remove(os.path.join(journal, "Журнал 02.12.2026 10_00_00.000 UTC.xlsx"))
        write_journal(journal, "02.12.2026 10_00_00.000 UTC", [nk_row("9", "Вырезать", "2")])
        second_name = os.path.join(journal, "Копия 02.12.2026 10_00_00.000 UTC.xlsx")
        os.replace(
            os.path.join(journal, "Журнал 02.12.2026 10_00_00.000 UTC.xlsx"),
            second_name,
        )
        write_journal(journal, "02.12.2026 10_00_00.000 UTC", [nk_row("8", "Годен", "3")])
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        self.assertIn("одной максимальной меткой", result["nk_report"]["skipped"])
        self.assertEqual(joints(db_path), [])

    def test_ccc_prefix_and_unreadable_file(self):
        folder, db_path = make_db()
        journal = tempfile.mkdtemp()
        write_journal(
            journal,
            "12.12.2026 11_53_28.000 UTC",
            [nk_row("1", "Годен", "1", iso="CCC-NAG-1")],
        )
        result = loader.load_missing_joints(db_path, dry_run=False, journal_folder=journal)
        iso = sqlite3.connect(db_path).execute('SELECT "ISO" FROM pipeline_weld_joint_iso').fetchone()[0]
        self.assertEqual(iso, "GCC-NAG-1")
        self.assertEqual(result["inserted"], 1)

        broken = tempfile.mkdtemp()
        with open(os.path.join(broken, "Журнал 12.12.2026 11_53_28.000 UTC.xlsx"), "wb") as handle:
            handle.write(b"not a workbook")
        skipped = loader.load_missing_joints(db_path, dry_run=False, journal_folder=broken)
        self.assertIn("не открывается", skipped["nk_report"]["skipped"])
        self.assertEqual(joints(db_path), ["1"])


if __name__ == "__main__":
    unittest.main()
