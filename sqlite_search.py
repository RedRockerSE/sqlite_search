#!/usr/bin/env python3
"""
SQLite Folder Search
---------------------
Recursively scans a folder structure or ZIP archive for SQLite database files,
then searches every table and every column in each database for a user-supplied
string.

GUI mode (no arguments):
    python sqlite_search.py

CLI mode:
    python sqlite_search.py --input /path/to/folder_or.zip \\
                            --search "needle" \\
                            --output results.csv \\
                            [--delimiter tab|comma|semicolon|pipe] \\
                            [--case-sensitive]

Requirements: standard library only (tkinter, sqlite3, os, threading, queue).
"""

import os
import sys
import csv
import queue
import shutil
import sqlite3
import tempfile
import threading
import zipfile
import argparse

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------

DB_EXTENSIONS = (".db", ".sqlite", ".sqlite3", ".db3")
SQLITE_HEADER  = b"SQLite format 3\x00"

DELIMITER_MAP = {
    "comma":     ",",
    "semicolon": ";",
    "tab":       "\t",
    "pipe":      "|",
}
DELIMITER_LABELS = ["Comma  ( , )", "Semicolon  ( ; )", "Tab  ( \\t )", "Pipe  ( | )"]
DELIMITER_KEYS   = ["comma", "semicolon", "tab", "pipe"]

CSV_FIELDS = ["database", "table", "column", "rowid", "value"]


# ---------------------------------------------------------------------------
# Core search helpers  (shared by GUI and CLI)
# ---------------------------------------------------------------------------

def is_sqlite_file(path):
    """Extension match OR valid SQLite magic header."""
    try:
        if path.lower().endswith(DB_EXTENSIONS):
            return True
        with open(path, "rb") as f:
            return f.read(16) == SQLITE_HEADER
    except (OSError, PermissionError):
        return False


def find_sqlite_files(root_folder, stop_event):
    """Yield full paths of SQLite files found recursively in a folder."""
    for dirpath, _dirs, filenames in os.walk(root_folder):
        if stop_event.is_set():
            return
        for name in filenames:
            if stop_event.is_set():
                return
            full_path = os.path.join(dirpath, name)
            if is_sqlite_file(full_path):
                yield full_path


def is_sqlite_zip_member(zf, info):
    """Check a zip member by extension or magic header."""
    if info.is_dir():
        return False
    if info.filename.lower().endswith(DB_EXTENSIONS):
        return True
    try:
        with zf.open(info) as f:
            return f.read(16) == SQLITE_HEADER
    except (zipfile.BadZipFile, OSError):
        return False


def find_sqlite_files_in_zip(zip_path, stop_event, extract_dir):
    """
    Yield (extracted_path, display_path) for every SQLite member in a ZIP.

    Files are extracted with flat numeric names (0.db, 1.db, …) so that
    zip-internal paths containing characters illegal on Windows (colons in
    timestamps, pipes in Android DB names, etc.) never touch the filesystem.
    display_path preserves the original archive-internal path for reporting.
    """
    with zipfile.ZipFile(zip_path) as zf:
        counter = 0
        for info in zf.infolist():
            if stop_event.is_set():
                return
            if not is_sqlite_zip_member(zf, info):
                continue
            target_path = os.path.join(extract_dir, f"{counter}.db")
            counter += 1
            with zf.open(info) as src, open(target_path, "wb") as dst:
                shutil.copyfileobj(src, dst)
            display_path = f"{os.path.basename(zip_path)}/{info.filename}"
            yield target_path, display_path


def search_database(db_path, search_term, case_sensitive, stop_event,
                    result_queue, display_path=None):
    """
    Search every table/column in db_path for search_term.
    Results are put on result_queue as ('match', label, table, payload_dict).
    db_path  — real on-disk path (may be a temp extract).
    display_path — label shown in results / CSV (original archive path if zipped).
    """
    label = display_path or db_path
    try:
        uri  = f"file:{db_path}?mode=ro"
        conn = sqlite3.connect(uri, uri=True, timeout=5)
        conn.text_factory = lambda b: b.decode("utf-8", errors="replace")
        cur  = conn.cursor()
        cur.execute(
            "SELECT name FROM sqlite_master "
            "WHERE type='table' AND name NOT LIKE 'sqlite_%';"
        )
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
                rowid  = row[0]
                values = row[1:]
                for col_name, value in zip(columns, values):
                    if value is None:
                        continue
                    text_value = str(value)
                    haystack   = text_value if case_sensitive else text_value.lower()
                    if needle in haystack:
                        snippet = (text_value if len(text_value) <= 200
                                   else text_value[:200] + "…")
                        result_queue.put(("match", label, table, {
                            "rowid":      rowid,
                            "column":     col_name,
                            "value":      snippet,
                            "full_value": text_value,
                        }))
        except sqlite3.Error as e:
            result_queue.put(("warn", label, table, str(e)))

    conn.close()


def write_csv(rows, file_path, delimiter):
    """Write a list of result dicts to a CSV file."""
    with open(file_path, "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=CSV_FIELDS, delimiter=delimiter)
        writer.writeheader()
        writer.writerows(rows)


# ---------------------------------------------------------------------------
# Background worker  (shared by GUI and CLI)
# ---------------------------------------------------------------------------

class SearchWorker(threading.Thread):
    def __init__(self, input_path, search_term, case_sensitive,
                 stop_event, result_queue):
        super().__init__(daemon=True)
        self.input_path    = input_path
        self.search_term   = search_term
        self.case_sensitive = case_sensitive
        self.stop_event    = stop_event
        self.result_queue  = result_queue
        self._temp_dir     = None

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
                        search_database(extracted_path, self.search_term,
                                        self.case_sensitive, self.stop_event,
                                        self.result_queue, display_path=display_path)
                except zipfile.BadZipFile as e:
                    self.result_queue.put(
                        ("error", self.input_path, None, f"Invalid zip file: {e}"))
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


# ---------------------------------------------------------------------------
# CLI entry point
# ---------------------------------------------------------------------------

def run_cli(args):
    """Headless search — prints progress to stdout, writes CSV on completion."""
    stop_event   = threading.Event()
    result_queue = queue.Queue()
    rows         = []
    match_count  = 0

    delimiter = DELIMITER_MAP.get(args.delimiter, ",")

    worker = SearchWorker(
        args.input, args.search, args.case_sensitive, stop_event, result_queue
    )
    worker.start()

    while True:
        try:
            kind, db_path, table, payload = result_queue.get(timeout=0.2)
        except queue.Empty:
            if not worker.is_alive():
                break
            continue

        if kind == "scanning":
            print(f"[SCAN]  {db_path}")
        elif kind == "match":
            match_count += 1
            print(f"[MATCH] {db_path} | {table} | {payload['column']} "
                  f"| row {payload['rowid']} | {payload['value']}")
            rows.append({
                "database": db_path,
                "table":    table,
                "column":   payload["column"],
                "rowid":    payload["rowid"],
                "value":    payload.get("full_value", payload["value"]),
            })
        elif kind == "error":
            print(f"[ERROR] {db_path}: {payload}", file=sys.stderr)
        elif kind == "done":
            print(f"\nDone — scanned {payload} database(s), "
                  f"found {match_count} match(es).")
            break

    if args.output:
        if rows:
            write_csv(rows, args.output, delimiter)
            print(f"Results written to: {args.output}")
        else:
            print("No matches — CSV not written.")


# ---------------------------------------------------------------------------
# GUI
# ---------------------------------------------------------------------------

def run_gui():
    import tkinter as tk
    from tkinter import ttk, filedialog, messagebox

    class App(tk.Tk):
        def __init__(self):
            super().__init__()
            self.title("SQLite Folder Search")
            self.geometry("1060x640")
            self.minsize(800, 500)

            self.stop_event      = threading.Event()
            self.result_queue    = queue.Queue()
            self.worker          = None
            self.match_count     = 0
            self.db_scanned_count = 0
            self.export_rows     = []

            self._build_ui()
            self._poll_queue()

        # ------------------------------------------------------------------
        def _build_ui(self):
            top = ttk.Frame(self, padding=10)
            top.pack(fill="x")

            # Row 0 — input path
            ttk.Label(top, text="Folder or ZIP:").grid(row=0, column=0, sticky="w")
            self.folder_var = tk.StringVar()
            ttk.Entry(top, textvariable=self.folder_var).grid(
                row=0, column=1, sticky="ew", padx=5)
            ttk.Button(top, text="Browse Folder…",
                       command=self._browse_folder).grid(row=0, column=2, padx=5)
            ttk.Button(top, text="Browse ZIP…",
                       command=self._browse_zip).grid(row=0, column=3, padx=5)

            # Row 1 — search term + case sensitive
            ttk.Label(top, text="Search for:").grid(
                row=1, column=0, sticky="w", pady=(8, 0))
            self.search_var = tk.StringVar()
            se = ttk.Entry(top, textvariable=self.search_var)
            se.grid(row=1, column=1, sticky="ew", padx=5, pady=(8, 0))
            se.bind("<Return>", lambda e: self._start_search())
            self.case_var = tk.BooleanVar(value=False)
            ttk.Checkbutton(top, text="Case sensitive",
                            variable=self.case_var).grid(
                row=1, column=2, columnspan=2, sticky="w", pady=(8, 0))

            # Row 2 — CSV delimiter selector
            ttk.Label(top, text="CSV delimiter:").grid(
                row=2, column=0, sticky="w", pady=(8, 0))
            self.delim_var = tk.StringVar(value="comma")
            delim_combo = ttk.Combobox(
                top, textvariable=self.delim_var,
                values=DELIMITER_LABELS, state="readonly", width=20)
            delim_combo.current(0)
            delim_combo.grid(row=2, column=1, sticky="w", padx=5, pady=(8, 0))
            # Keep delim_var in sync with the key (not the display label)
            def _on_delim_change(event):
                idx = DELIMITER_LABELS.index(delim_combo.get())
                self.delim_var.set(DELIMITER_KEYS[idx])
            delim_combo.bind("<<ComboboxSelected>>", _on_delim_change)
            self._delim_combo = delim_combo   # keep reference

            top.columnconfigure(1, weight=1)

            # Button bar
            btn_frame = ttk.Frame(self, padding=(10, 4))
            btn_frame.pack(fill="x")
            self.start_btn = ttk.Button(btn_frame, text="Start Search",
                                        command=self._start_search)
            self.start_btn.pack(side="left")
            self.stop_btn = ttk.Button(btn_frame, text="Stop",
                                       command=self._stop_search, state="disabled")
            self.stop_btn.pack(side="left", padx=5)
            ttk.Button(btn_frame, text="Clear Results",
                       command=self._clear_results).pack(side="left", padx=5)
            ttk.Button(btn_frame, text="Export CSV…",
                       command=self._export_csv).pack(side="left", padx=5)

            # Status bar
            self.status_var = tk.StringVar(value="Ready.")
            ttk.Label(self, textvariable=self.status_var,
                      anchor="w", padding=(10, 4)).pack(fill="x")

            # Results treeview
            cols = ("database", "table", "column", "rowid", "value")
            self.tree = ttk.Treeview(self, columns=cols, show="headings")
            for col, label, width in [
                ("database", "Database File",  280),
                ("table",    "Table",          120),
                ("column",   "Column",         120),
                ("rowid",    "Row ID",          70),
                ("value",    "Matched Value",  360),
            ]:
                self.tree.heading(col, text=label)
                self.tree.column(col, width=width, anchor="w")

            vsb = ttk.Scrollbar(self, orient="vertical",   command=self.tree.yview)
            hsb = ttk.Scrollbar(self, orient="horizontal",  command=self.tree.xview)
            self.tree.configure(yscrollcommand=vsb.set, xscrollcommand=hsb.set)
            self.tree.pack(side="left", fill="both", expand=True,
                           padx=(10, 0), pady=(0, 10))
            vsb.pack(side="left", fill="y", pady=(0, 10))
            hsb.pack(side="bottom", fill="x", padx=10)
            self.tree.bind("<Double-1>", self._show_full_value)

        # ------------------------------------------------------------------
        def _browse_folder(self):
            p = filedialog.askdirectory()
            if p:
                self.folder_var.set(p)

        def _browse_zip(self):
            p = filedialog.askopenfilename(
                title="Select ZIP file",
                filetypes=[("ZIP archives", "*.zip"), ("All files", "*.*")])
            if p:
                self.folder_var.set(p)

        def _start_search(self):
            input_path = self.folder_var.get().strip()
            term       = self.search_var.get()

            if not input_path or not (
                    os.path.isdir(input_path) or
                    (os.path.isfile(input_path) and zipfile.is_zipfile(input_path))):
                messagebox.showerror(
                    "Invalid input",
                    "Please choose a valid folder or ZIP file.")
                return
            if not term:
                messagebox.showerror("Missing search term",
                                     "Please enter a string to search for.")
                return

            self._clear_results()
            self.stop_event   = threading.Event()
            self.result_queue = queue.Queue()
            self.match_count  = 0
            self.db_scanned_count = 0

            self.start_btn.config(state="disabled")
            self.stop_btn.config(state="normal")
            self.status_var.set("Searching…")

            self.worker = SearchWorker(
                input_path, term, self.case_var.get(),
                self.stop_event, self.result_queue)
            self.worker.start()

        def _stop_search(self):
            self.stop_event.set()
            self.status_var.set("Stopping…")

        def _clear_results(self):
            for item in self.tree.get_children():
                self.tree.delete(item)
            self.match_count = 0
            self.export_rows = []

        def _export_csv(self):
            if not self.export_rows:
                messagebox.showinfo("No results",
                                    "There are no findings to export yet.")
                return

            file_path = filedialog.asksaveasfilename(
                title="Export findings as CSV",
                defaultextension=".csv",
                filetypes=[("CSV files", "*.csv"), ("All files", "*.*")],
                initialfile="sqlite_search_results.csv",
            )
            if not file_path:
                return

            # Resolve the chosen key from the combobox display label
            idx       = self._delim_combo.current()
            delim_key = DELIMITER_KEYS[idx] if idx >= 0 else self.delim_var.get()
            delimiter = DELIMITER_MAP.get(delim_key, ",")

            try:
                write_csv(self.export_rows, file_path, delimiter)
            except OSError as e:
                messagebox.showerror("Export failed",
                                     f"Could not write CSV file:\n{e}")
                return

            messagebox.showinfo(
                "Export complete",
                f"Exported {len(self.export_rows)} finding(s) to:\n{file_path}")

        def _show_full_value(self, _event):
            sel = self.tree.selection()
            if not sel:
                return
            vals = self.tree.item(sel[0], "values")
            if not vals:
                return
            win = tk.Toplevel(self)
            win.title("Full value")
            win.geometry("560x320")
            txt = tk.Text(win, wrap="word")
            txt.insert("1.0",
                       f"Database : {vals[0]}\n"
                       f"Table    : {vals[1]}\n"
                       f"Column   : {vals[2]}\n"
                       f"Row ID   : {vals[3]}\n\n"
                       f"Value:\n{vals[4]}")
            txt.config(state="disabled")
            txt.pack(fill="both", expand=True, padx=10, pady=10)

        # ------------------------------------------------------------------
        def _poll_queue(self):
            try:
                while True:
                    kind, db_path, table, payload = self.result_queue.get_nowait()
                    if kind == "scanning":
                        self.db_scanned_count += 1
                        self.status_var.set(
                            f"Scanning ({self.db_scanned_count}): {db_path}")
                    elif kind == "match":
                        self.match_count += 1
                        self.tree.insert("", "end", values=(
                            db_path, table,
                            payload["column"], payload["rowid"], payload["value"]))
                        self.export_rows.append({
                            "database": db_path,
                            "table":    table,
                            "column":   payload["column"],
                            "rowid":    payload["rowid"],
                            "value":    payload.get("full_value", payload["value"]),
                        })
                    elif kind == "error":
                        self.status_var.set(
                            f"Error reading {db_path}: {payload}")
                    elif kind == "done":
                        self.start_btn.config(state="normal")
                        self.stop_btn.config(state="disabled")
                        self.status_var.set(
                            f"Done. Scanned {payload} database(s), "
                            f"found {self.match_count} match(es).")
            except queue.Empty:
                pass
            self.after(100, self._poll_queue)

    app = App()
    app.mainloop()


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def build_arg_parser():
    p = argparse.ArgumentParser(
        prog="sqlite_search",
        description=(
            "Recursively search SQLite databases inside a folder or ZIP for a string.\n"
            "Run without arguments to launch the GUI."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  python sqlite_search.py\n"
            "  python sqlite_search.py --input extraction/ --search '+46701234567' --output hits.csv\n"
            "  python sqlite_search.py --input dump.zip --search 'needle' --output out.csv --delimiter semicolon\n"
            "  python sqlite_search.py --input dump.zip --search 'Token' --case-sensitive\n"
        ),
    )
    p.add_argument("--input",  "-i", metavar="PATH",
                   help="Folder or ZIP file to search")
    p.add_argument("--search", "-s", metavar="TERM",
                   help="String to search for")
    p.add_argument("--output", "-o", metavar="FILE",
                   help="CSV output file path (optional in CLI mode)")
    p.add_argument("--delimiter", "-d",
                   choices=DELIMITER_KEYS, default="comma",
                   help="CSV field delimiter (default: comma)")
    p.add_argument("--case-sensitive", "-c", action="store_true",
                   help="Enable case-sensitive matching")
    return p


if __name__ == "__main__":
    parser = build_arg_parser()
    args   = parser.parse_args()

    # Launch GUI when no CLI arguments are given
    if not args.input and not args.search:
        run_gui()
    else:
        # Validate required CLI args
        errors = []
        if not args.input:
            errors.append("--input is required in CLI mode")
        if not args.search:
            errors.append("--search is required in CLI mode")
        if errors:
            for e in errors:
                print(f"error: {e}", file=sys.stderr)
            parser.print_usage(sys.stderr)
            sys.exit(1)

        input_path = args.input
        if not os.path.exists(input_path):
            print(f"error: path not found: {input_path}", file=sys.stderr)
            sys.exit(1)
        if os.path.isfile(input_path) and not zipfile.is_zipfile(input_path):
            print(f"error: file is not a valid ZIP archive: {input_path}",
                  file=sys.stderr)
            sys.exit(1)

        run_cli(args)
