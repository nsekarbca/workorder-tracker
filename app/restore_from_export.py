"""
Put a WorkFlow Hub data backup (the zip from Admin > Backup > Download data backup, or the emailed one)
back into an EMPTY database - SQLite or Supabase / PostgreSQL.

    python tools/restore_from_export.py WorkFlowHub_data_20261130_2230.zip --db-url "postgresql://user:pass@host:5432/postgres"
    python tools/restore_from_export.py backup.zip --db-url sqlite:///restored.db

Run it from the application folder (the one that contains the "app" folder). The tables are created if missing.
The target database must have no users yet; add --wipe to clear it first (careful!).
Empty cells come back as NULL.
"""
import argparse, csv, io, json, os, sys, zipfile
from datetime import date, datetime

ap = argparse.ArgumentParser()
ap.add_argument("zip"); ap.add_argument("--db-url", required=True); ap.add_argument("--wipe", action="store_true")
a = ap.parse_args()
os.environ["DATABASE_URL"] = a.db_url
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
csv.field_size_limit(1 << 30)

from sqlalchemy import text, Boolean, Date, DateTime, Float, Integer, Numeric, JSON      # noqa: E402
from app.database import Base, engine                                                       # noqa: E402
from app import models                                                                      # noqa: E402,F401

Base.metadata.create_all(bind=engine)
tables = Base.metadata.sorted_tables


def conv(col, v):
    if v == "":
        return None
    t = col.type
    if isinstance(t, Boolean):
        return v.strip().lower() in ("1", "true", "t", "yes")
    if isinstance(t, Integer):
        return int(float(v))
    if isinstance(t, (Float, Numeric)):
        return float(v)
    if isinstance(t, DateTime):
        return datetime.fromisoformat(v)
    if isinstance(t, Date):
        return date.fromisoformat(v[:10])
    if isinstance(t, JSON):
        return json.loads(v)
    return v


with engine.begin() as conn:
    if conn.execute(text("SELECT COUNT(*) FROM users")).scalar():
        if not a.wipe:
            sys.exit("The target database already has users. Use an empty database, or add --wipe to clear it first.")
        for t in reversed(tables):
            conn.execute(t.delete())
    z = zipfile.ZipFile(a.zip)
    names = set(z.namelist())
    for t in tables:
        fn = f"{t.name}.csv"
        if fn not in names:
            print(f"  skip {t.name} (not in the zip)"); continue
        rows = list(csv.DictReader(io.TextIOWrapper(z.open(fn), encoding="utf-8", newline="")))
        cols = {c.name: c for c in t.columns}
        batch = [{k: conv(cols[k], v) for k, v in r.items() if k in cols} for r in rows]
        for i in range(0, len(batch), 1000):
            conn.execute(t.insert(), batch[i:i + 1000])
        print(f"  {t.name}: {len(batch)} rows")
    if engine.dialect.name == "postgresql":            # keep the id counters ahead of the restored ids
        for t in tables:
            if "id" in t.c and isinstance(t.c.id.type, Integer):
                conn.execute(text(f"SELECT setval(pg_get_serial_sequence('{t.name}', 'id'), COALESCE((SELECT MAX(id) FROM {t.name}), 1), (SELECT MAX(id) FROM {t.name}) IS NOT NULL)"))
print("Restore finished.")
