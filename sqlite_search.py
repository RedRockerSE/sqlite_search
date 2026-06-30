#!/usr/bin/env python3
"""
SQLite Folder Search
---------------------
Recursively scans a folder structure for SQLite database files, then
searches every table and every text-like column in each database for
a user-supplied string.

Usage:
    python sqlite_search.py

Requirements: standard library only (tkinter, sqlite3, os, threading, queue).
"""

import os
import sqlite3
import threading
import queue
import sys
import zipfile
import tempfile
import shutil
import csv
import tkinter as tk
from tkinter import ttk, filedialog, messagebox

# File extensions that are considered candidate SQLite databases.
DB_EXTENSIONS = (".db", ".sqlite", ".sqlite3", ".db3")

# Magic header that all valid SQLite files start with.
SQLITE_HEADER = b"SQLite format 3\x00"


def is_sqlite_file(path):
    """Quick check: extension match OR valid SQLite header (covers files with no/odd extension)."""
    try:
        if path.lower().endswith(DB_EXTENSIONS):
            return True
        with open(path, "rb") as f:
            header = f.read(16)
        return header == SQLITE_HEADER
    except (OSError, PermissionError):
        return False


def find_sqlite_files(root_folder, stop_event):
    """Generator yielding full paths of SQLite files found recursively."""
    for dirpath, _dirnames, filenames in os.walk(root_folder):
        if stop_event.is_set():
            return
        for name in filenames:
            if stop_event.is_set():
                return
            full_path = os.path.join(dirpath, name)
            if is_sqlite_file(full_path):
                yield full_path


def is_sqlite_zip_member(zf, info):
    """Check a zip member's extension or magic header without fully extracting it."""
    if info.is_dir():
        return False
    if info.filename.lower().endswith(DB_EXTENSIONS):
        return True
    try:
        with zf.open(info) as f:
            header = f.read(16)
        return header == SQLITE_HEADER
    except (zipfile.BadZipFile, OSError):
        return False


def find_sqlite_files_in_zip(zip_path, stop_event, extract_dir):
    """
    Extract candidate SQLite members from a zip file (recursively, including
    nested zips at any depth inside the archive's folder structure) into
    extract_dir, yielding (extracted_path, display_path) tuples.
    display_path mirrors the original location inside the archive, e.g.
    'archive.zip/sub/folder/file.db'.
    """
    try:
        with zipfile.ZipFile(zip_path) as zf:
            for info in zf.infolist():
                if stop_event.is_set():
                    return
                if not is_sqlite_zip_member(zf, info):
                    continue
                # Preserve relative folder structure when extracting, to avoid name clashes.
                safe_rel_path = info.filename.replace("\\", "/").lstrip("/")
                target_path = os.path.join(extract_dir, safe_rel_path)
                os.makedirs(os.path.dirname(target_path), exist_ok=True)
                with zf.open(info) as src, open(target_path, "wb") as dst:
                    shutil.copyfileobj(src, dst)
                display_path = f"{os.path.basename(zip_path)}/{info.filename}"
                yield target_path, display_path
    except zipfile.BadZipFile as e:
        raise


def search_database(db_path, search_term, case_sensitive, stop_event, result_queue, display_path=None):
    """Open a single SQLite db read-only and search every table/column for search_term.

    db_path is the real on-disk path used to open the file; display_path is the
    label shown in the results (useful when db_path is a temp-extracted copy of
    a file that originally lived inside a zip archive).
    """
    label = display_path or db_path
    try:
        uri = f"file:{db_path}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=5)
        conn.text_factory = lambda b: b.decode("utf-8", errors="replace")
        cur = conn.cursor()

        cur.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%';")
        tables = [row[0] for row in cur.fetchall()]
    except sqlite3.Error as e:
        result_queue.put(("error", label, None, str(e)))
        return

    needle = search_term if case_sensitive else search_term.lower()

    for table in tables:
        if stop_event.is_set():
            break
        try:
            cur.execute(f'PRAGMA table_info("{table}")')
            columns = [row[1] for row in cur.fetchall()]
            if not columns:
                continue

            quoted_cols = ", ".join(f'"{c}"' for c in columns)
            cur.execute(f'SELECT rowid, {quoted_cols} FROM "{table}"')

            for row in cur:
                if stop_event.is_set():
                    break
                rowid = row[0]
                values = row[1:]
                for col_name, value in zip(columns, values):
                    if value is None:
                        continue
                    text_value = str(value)
                    haystack = text_value if case_sensitive else text_value.lower()
                    if needle in haystack:
                        snippet = text_value if len(text_value) <= 200 else text_value[:200] + "..."
                        result_queue.put((
                            "match", label, table,
                            {"rowid": rowid, "column": col_name, "value": snippet, "full_value": text_value}
                        ))
        except sqlite3.Error as e:
            result_queue.put(("warn", label, table, str(e)))
            continue

    conn.close()


class SearchWorker(threading.Thread):
    def __init__(self, input_path, search_term, case_sensitive, stop_event, result_queue):
        super().__init__(daemon=True)
        self.input_path = input_path
        self.search_term = search_term
        self.case_sensitive = case_sensitive
        self.stop_event = stop_event
        self.result_queue = result_queue
        self._temp_dir = None

    def run(self):
        db_count = 0
        try:
            if os.path.isfile(self.input_path) and zipfile.is_zipfile(self.input_path):
                self._temp_dir = tempfile.mkdtemp(prefix="sqlite_search_")
                try:
                    for extracted_path, display_path in find_sqlite_files_in_zip(
                            self.input_path, self.stop_event, self._temp_dir):
                        if self.stop_event.is_set():
                            break
                        db_count += 1
                        self.result_queue.put(("scanning", display_path, None, None))
                        search_database(extracted_path, self.search_term, self.case_sensitive,
                                         self.stop_event, self.result_queue, display_path=display_path)
                except zipfile.BadZipFile as e:
                    self.result_queue.put(("error", self.input_path, None, f"Invalid zip file: {e}"))
            else:
                for db_path in find_sqlite_files(self.input_path, self.stop_event):
                    if self.stop_event.is_set():
                        break
                    db_count += 1
                    self.result_queue.put(("scanning", db_path, None, None))
                    search_database(db_path, self.search_term, self.case_sensitive,
                                     self.stop_event, self.result_queue)
        finally:
            if self._temp_dir:
                shutil.rmtree(self._temp_dir, ignore_errors=True)
            self.result_queue.put(("done", None, None, db_count))


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("SQLite Folder Search")
        self.geometry("1000x600")
        self.minsize(800, 500)

        self.stop_event = threading.Event()
        self.result_queue = queue.Queue()
        self.worker = None
        self.match_count = 0
        self.db_scanned_count = 0
        self.export_rows = []

        self._build_ui()
        self._poll_queue()

    # ---------- UI construction ----------
    def _build_ui(self):
        top = ttk.Frame(self, padding=10)
        top.pack(fill="x")

        ttk.Label(top, text="Folder or ZIP:").grid(row=0, column=0, sticky="w")
        self.folder_var = tk.StringVar()
        folder_entry = ttk.Entry(top, textvariable=self.folder_var)
        folder_entry.grid(row=0, column=1, sticky="ew", padx=5)
        ttk.Button(top, text="Browse Folder...", command=self._browse_folder).grid(row=0, column=2, padx=5)
        ttk.Button(top, text="Browse ZIP...", command=self._browse_zip).grid(row=0, column=3, padx=5)

        ttk.Label(top, text="Search for:").grid(row=1, column=0, sticky="w", pady=(8, 0))
        self.search_var = tk.StringVar()
        search_entry = ttk.Entry(top, textvariable=self.search_var)
        search_entry.grid(row=1, column=1, sticky="ew", padx=5, pady=(8, 0))
        search_entry.bind("<Return>", lambda e: self._start_search())

        self.case_var = tk.BooleanVar(value=False)
        ttk.Checkbutton(top, text="Case sensitive", variable=self.case_var).grid(
            row=1, column=2, columnspan=2, sticky="w", pady=(8, 0))

        top.columnconfigure(1, weight=1)

        btn_frame = ttk.Frame(self, padding=(10, 0))
        btn_frame.pack(fill="x")
        self.start_btn = ttk.Button(btn_frame, text="Start Search", command=self._start_search)
        self.start_btn.pack(side="left")
        self.stop_btn = ttk.Button(btn_frame, text="Stop", command=self._stop_search, state="disabled")
        self.stop_btn.pack(side="left", padx=5)
        ttk.Button(btn_frame, text="Clear Results", command=self._clear_results).pack(side="left", padx=5)
        self.export_btn = ttk.Button(btn_frame, text="Export CSV...", command=self._export_csv)
        self.export_btn.pack(side="left", padx=5)

        self.status_var = tk.StringVar(value="Ready.")
        ttk.Label(self, textvariable=self.status_var, anchor="w", padding=(10, 5)).pack(fill="x")

        # Results table
        columns = ("database", "table", "column", "rowid", "value")
        self.tree = ttk.Treeview(self, columns=columns, show="headings")
        headings = {
            "database": ("Database File", 280),
            "table": ("Table", 120),
            "column": ("Column", 120),
            "rowid": ("Row ID", 70),
            "value": ("Matched Value", 350),
        }
        for col, (label, width) in headings.items():
            self.tree.heading(col, text=label)
            self.tree.column(col, width=width, anchor="w")

        vsb = ttk.Scrollbar(self, orient="vertical", command=self.tree.yview)
        hsb = ttk.Scrollbar(self, orient="horizontal", command=self.tree.xview)
        self.tree.configure(yscrollcommand=vsb.set, xscrollcommand=hsb.set)

        self.tree.pack(side="left", fill="both", expand=True, padx=(10, 0), pady=(0, 10))
        vsb.pack(side="left", fill="y", pady=(0, 10))
        hsb.pack(side="bottom", fill="x", padx=10)

        self.tree.bind("<Double-1>", self._show_full_value)

    # ---------- Event handlers ----------
    def _browse_folder(self):
        folder = filedialog.askdirectory()
        if folder:
            self.folder_var.set(folder)

    def _browse_zip(self):
        zip_path = filedialog.askopenfilename(
            title="Select ZIP file",
            filetypes=[("ZIP archives", "*.zip"), ("All files", "*.*")]
        )
        if zip_path:
            self.folder_var.set(zip_path)

    def _start_search(self):
        input_path = self.folder_var.get().strip()
        term = self.search_var.get()

        is_valid_folder = os.path.isdir(input_path)
        is_valid_zip = os.path.isfile(input_path) and zipfile.is_zipfile(input_path)

        if not input_path or not (is_valid_folder or is_valid_zip):
            messagebox.showerror(
                "Invalid input",
                "Please choose a valid folder or a valid ZIP file to search."
            )
            return
        if not term:
            messagebox.showerror("Missing search term", "Please enter a string to search for.")
            return

        self._clear_results()
        self.stop_event = threading.Event()
        self.result_queue = queue.Queue()
        self.match_count = 0
        self.db_scanned_count = 0

        self.start_btn.config(state="disabled")
        self.stop_btn.config(state="normal")
        self.status_var.set("Searching...")

        self.worker = SearchWorker(input_path, term, self.case_var.get(), self.stop_event, self.result_queue)
        self.worker.start()

    def _stop_search(self):
        self.stop_event.set()
        self.status_var.set("Stopping...")

    def _clear_results(self):
        for item in self.tree.get_children():
            self.tree.delete(item)
        self.match_count = 0
        self.export_rows = []

    def _export_csv(self):
        if not self.export_rows:
            messagebox.showinfo("No results", "There are no findings to export yet.")
            return

        file_path = filedialog.asksaveasfilename(
            title="Export findings as CSV",
            defaultextension=".csv",
            filetypes=[("CSV files", "*.csv"), ("All files", "*.*")],
            initialfile="sqlite_search_results.csv",
        )
        if not file_path:
            return

        try:
            with open(file_path, "w", newline="", encoding="utf-8-sig") as f:
                writer = csv.DictWriter(
                    f, fieldnames=["database", "table", "column", "rowid", "value"]
                )
                writer.writeheader()
                writer.writerows(self.export_rows)
        except OSError as e:
            messagebox.showerror("Export failed", f"Could not write CSV file:\n{e}")
            return

        messagebox.showinfo(
            "Export complete",
            f"Exported {len(self.export_rows)} finding(s) to:\n{file_path}"
        )

    def _show_full_value(self, _event):
        selected = self.tree.selection()
        if not selected:
            return
        values = self.tree.item(selected[0], "values")
        if not values:
            return
        win = tk.Toplevel(self)
        win.title("Full value")
        win.geometry("500x300")
        text = tk.Text(win, wrap="word")
        text.insert("1.0", f"Database: {values[0]}\nTable: {values[1]}\nColumn: {values[2]}\nRowID: {values[3]}\n\nValue:\n{values[4]}")
        text.config(state="disabled")
        text.pack(fill="both", expand=True, padx=10, pady=10)

    # ---------- Queue polling (keeps GUI thread safe) ----------
    def _poll_queue(self):
        try:
            while True:
                kind, db_path, table, payload = self.result_queue.get_nowait()
                if kind == "scanning":
                    self.db_scanned_count += 1
                    self.status_var.set(f"Scanning ({self.db_scanned_count}): {db_path}")
                elif kind == "match":
                    self.match_count += 1
                    self.tree.insert("", "end", values=(
                        db_path, table, payload["column"], payload["rowid"], payload["value"]
                    ))
                    self.export_rows.append({
                        "database": db_path,
                        "table": table,
                        "column": payload["column"],
                        "rowid": payload["rowid"],
                        "value": payload.get("full_value", payload["value"]),
                    })
                elif kind == "warn":
                    pass  # could log to a status panel if desired
                elif kind == "error":
                    self.status_var.set(f"Error reading {db_path}: {payload}")
                elif kind == "done":
                    self.start_btn.config(state="normal")
                    self.stop_btn.config(state="disabled")
                    self.status_var.set(
                        f"Done. Scanned {payload} database(s), found {self.match_count} match(es)."
                    )
        except queue.Empty:
            pass
        self.after(100, self._poll_queue)


if __name__ == "__main__":
    if sys.platform == "darwin":
        try:
            from tkinter import font
        except Exception:
            pass
    app = App()
    app.mainloop()
