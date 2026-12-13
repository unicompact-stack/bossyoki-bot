#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""bridge_migrate.py — идемпотентные миграции для моста ПК ↔ Qwen.

Создаёт то, чего нет (можно запускать повторно):
  • ext_tasks (очередь задач), колонки started_at и reported;
  • bridge_heartbeat (ПК жив?);
  • индекс по ext_tasks(status).

Запуск:  python bridge_migrate.py
"""

import psycopg2

from bridge import DB_URL, connect_db, log

DDL = [
    (
        'ext_tasks: таблица',
        """
        CREATE TABLE IF NOT EXISTS ext_tasks (
            id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
            user_id BIGINT NOT NULL,
            text TEXT NOT NULL,
            status TEXT NOT NULL DEFAULT 'pending',
            result TEXT DEFAULT '',
            reported BOOLEAN DEFAULT FALSE,
            created_at TIMESTAMP DEFAULT NOW(),
            done_at TIMESTAMP
        )
        """,
    ),
    (
        'ext_tasks: started_at',
        'ALTER TABLE ext_tasks ADD COLUMN IF NOT EXISTS started_at TIMESTAMP',
    ),
    (
        'ext_tasks: reported',
        'ALTER TABLE ext_tasks ADD COLUMN IF NOT EXISTS reported BOOLEAN DEFAULT FALSE',
    ),
    (
        'bridge_heartbeat: таблица',
        """
        CREATE TABLE IF NOT EXISTS bridge_heartbeat (
            id INT PRIMARY KEY DEFAULT 1,
            last_seen TIMESTAMP NOT NULL DEFAULT NOW()
        )
        """,
    ),
    (
        'индекс: ext_tasks(status)',
        'CREATE INDEX IF NOT EXISTS ext_tasks_status_idx ON ext_tasks (status)',
    ),
]


def main():
    if not DB_URL:
        log.error('Нет SUPABASE_KEY (или BRIDGE_DB_URL) в .env')
        return 1

    conn = connect_db()
    ok = True
    try:
        for name, sql in DDL:
            try:
                with conn.cursor() as cur:
                    cur.execute(sql)
                log.info(f'OK  {name}')
            except psycopg2.Error as e:
                ok = False
                log.error(f'FAIL {name}: {e}')

        with conn.cursor() as cur:
            cur.execute(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_name = 'ext_tasks' ORDER BY ordinal_position"
            )
            log.info('ext_tasks: ' + ', '.join(r[0] for r in cur.fetchall()))
            cur.execute("SELECT to_regclass('public.bridge_heartbeat')")
            log.info('bridge_heartbeat: %s', cur.fetchone()[0])
    finally:
        conn.close()
    return 0 if ok else 1


if __name__ == '__main__':
    raise SystemExit(main())