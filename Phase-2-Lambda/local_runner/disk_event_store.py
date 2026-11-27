
import json
import sqlite3
import tempfile
from pathlib import Path


class DiskEventStore:

    def __init__(self):

        self.temp_dir = tempfile.TemporaryDirectory(
            prefix="aqi_batch_"
        )

        self.db_path = (
            Path(self.temp_dir.name) / "events.db"
        )

        self.conn = sqlite3.connect(self.db_path)

        # Limit SQLite page cache to approximately 8 MiB
        self.conn.execute("PRAGMA cache_size = -8192")
        self.conn.execute("PRAGMA temp_store = FILE")

        self.conn.execute("""
            CREATE TABLE events (
                event_id TEXT PRIMARY KEY,
                payload TEXT NOT NULL
            )
        """)

    def add_many(self, events):

        self.conn.executemany("""
            INSERT INTO events(event_id, payload)
            VALUES (?, ?)
            ON CONFLICT(event_id)
            DO UPDATE SET payload = excluded.payload
        """, (
            (
                ev["event_id"],
                json.dumps(ev, separators=(",", ":"))
            )
            for ev in events
        ))

        self.conn.commit()

    def values(self):

        cursor = self.conn.execute("""
            SELECT payload
            FROM events
            ORDER BY rowid
        """)

        try:
            for row in cursor:
                yield json.loads(row[0])
        finally:
            cursor.close()

    def __len__(self):

        return self.conn.execute(
            "SELECT COUNT(*) FROM events"
        ).fetchone()[0]

    def close(self):

        self.conn.close()
        self.temp_dir.cleanup()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
