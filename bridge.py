#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
bridge.py — мост «ПК ↔ Supabase ↔ Qwen».

Бот в Render только кладёт задачу в ext_tasks (status='pending').
Этот скрипт на ПК:
  1) пишет heartbeat в bridge_heartbeat (бот понимает, включён ли ПК);
  2) атомарно забирает одну pending-задачу (UPDATE ... FOR UPDATE SKIP LOCKED);
  3) запускает Qwen Deep Research через http://127.0.0.1:3002/api/run;
  4) ждёт файл ответа в qwen-agent/responses/research_*.txt;
  5) пишет результат в ext_tasks: status='done' или 'error' + причина.
Отчёт в ВК отправляет бот в Render.

Запуск:   python bridge.py     (остановка — Ctrl+C)

Нужно:
  • .env с SUPABASE_KEY (та же база, что у бота);
  • запущенный qwen-agent: server.js на порту 3002 и живая сессия Qwen.

Переменные окружения (необязательные):
  BRIDGE_DB_URL, QWEN_DIR, QWEN_API, BRIDGE_POLL_SEC (600),
  BRIDGE_HEARTBEAT_SEC (60), BRIDGE_MAX_WAIT_SEC (1800),
  BRIDGE_STALE_RUNNING_MIN (45), BRIDGE_MAX_RESULT_CHARS (20000).
"""

import logging
import os
import time
from datetime import datetime, timedelta, timezone

import psycopg2
import requests

try:
    from dotenv import load_dotenv
except ImportError:
    load_dotenv = None

# === Настройки ===

DIR = os.path.dirname(os.path.abspath(__file__))

if load_dotenv:
    for _env_path in (os.path.join(DIR, '.env'), os.path.join(os.path.dirname(DIR), '.env')):
        if os.path.exists(_env_path):
            load_dotenv(_env_path)
            break

DB_URL = (os.getenv('BRIDGE_DB_URL') or os.getenv('SUPABASE_KEY') or '').strip()
QWEN_DIR = os.getenv('QWEN_DIR') or os.path.join(os.path.dirname(DIR), 'qwen-agent')
QWEN_API = (os.getenv('QWEN_API') or 'http://127.0.0.1:3002').rstrip('/')

RESPONSES_DIR = os.path.join(QWEN_DIR, 'responses')
STATUS_FILE = os.path.join(QWEN_DIR, 'research-status.txt')
PID_FILE = os.path.join(QWEN_DIR, 'research.pid')
LOG_FILE = os.path.join(DIR, 'bridge.log')

POLL_SEC = int(os.getenv('BRIDGE_POLL_SEC', '600'))
HEARTBEAT_SEC = int(os.getenv('BRIDGE_HEARTBEAT_SEC', '60'))
MAX_WAIT_SEC = int(os.getenv('BRIDGE_MAX_WAIT_SEC', '1800'))
STALE_RUNNING_MIN = int(os.getenv('BRIDGE_STALE_RUNNING_MIN', '45'))
MAX_RESULT_CHARS = int(os.getenv('BRIDGE_MAX_RESULT_CHARS', '20000'))
TICK_SEC = 10
API_TIMEOUT_SEC = 10

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE, encoding='utf-8'),
        logging.StreamHandler(),
    ],
)
log = logging.getLogger('bridge')


class QwenError(RuntimeError):
    """Понятная человеку ошибка выполнения задачи (уйдёт в ВК)."""


# === БД ===

def connect_db():
    """Отдельное соединение в autocommit: мост не держит транзакций."""
    conn = psycopg2.connect(DB_URL, connect_timeout=10)
    conn.autocommit = True
    return conn


def write_heartbeat(conn):
    """«ПК жив»: бот считает ПК онлайн, если запись свежее 15 минут."""
    with conn.cursor() as cur:
        cur.execute(
            'INSERT INTO bridge_heartbeat (id, last_seen) VALUES (1, NOW()) '
            'ON CONFLICT (id) DO UPDATE SET last_seen = EXCLUDED.last_seen'
        )


def close_stale_tasks(conn):
    """Задачи, застрявшие в running (ПК выключили посреди работы), закрываем
    ошибкой — иначе они навсегда останутся «в работе» и пользователь не узнает."""
    cutoff = datetime.now(timezone.utc).replace(tzinfo=None) - timedelta(minutes=STALE_RUNNING_MIN)
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE ext_tasks SET status = 'error', done_at = NOW(), result = %s "
            "WHERE status = 'running' AND started_at IS NOT NULL AND started_at < %s "
            "RETURNING id",
            ('⏱ Задача зависла: ПК выключился или Qwen не ответил за '
             f'{STALE_RUNNING_MIN} мин. Отправь её заново.', cutoff),
        )
        ids = [row[0] for row in cur.fetchall()]
    if ids:
        log.warning(f'Закрыл зависшие задачи: {ids}')


def claim_task(conn):
    """Атомарно забрать одну pending-задачу.

    FOR UPDATE SKIP LOCKED — два моста или два окна не возьмут одну задачу:
    второй увидит пустой результат.
    """
    with conn.cursor() as cur:
        cur.execute(
            "UPDATE ext_tasks SET status = 'running', started_at = NOW() "
            "WHERE id IN ("
            "    SELECT id FROM ext_tasks WHERE status = 'pending' "
            "    ORDER BY id FOR UPDATE SKIP LOCKED LIMIT 1"
            ") "
            "RETURNING id, user_id, text"
        )
        return cur.fetchone()


def finish_task(conn, task_id, status, result):
    """Записать итог. status='done'/'error' — отчёт в ВК отправит бот."""
    with conn.cursor() as cur:
        cur.execute(
            'UPDATE ext_tasks SET status = %s, result = %s, done_at = NOW() WHERE id = %s',
            (status, result, task_id),
        )
    log.info(f'Задача #{task_id}: {status}')


# === Qwen ===

def qwen_status():
    """Строка из research-status.txt: «Запущен: …» / «Готово: …» / «Ошибка: …»."""
    try:
        with open(STATUS_FILE, encoding='utf-8', errors='replace') as f:
            return f.read().strip()
    except OSError:
        return ''


def status_mtime():
    """Время последней записи статуса — чтобы не спутать старый «Ошибка» с новым."""
    try:
        return os.path.getmtime(STATUS_FILE)
    except OSError:
        return 0.0


def pid_alive(pid):
    """Живой ли процесс. На Windows os.kill(pid, 0) слать нельзя — он шлёт Ctrl+C."""
    if not pid:
        return False
    try:
        pid = int(pid)
    except (TypeError, ValueError):
        return False
    if os.name == 'nt':
        import ctypes
        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        handle = ctypes.windll.kernel32.OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION, False, pid)
        if not handle:
            return False
        try:
            code = ctypes.c_ulong()
            if not ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(code)):
                return False
            return code.value == STILL_ACTIVE
        finally:
            ctypes.windll.kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
        return True
    except OSError:
        return False


def qwen_busy():
    """Идёт ли уже исследование. «Запущен» + живой PID: иначе статус протух
    (процесс упал), и цикл не должен блокироваться навсегда."""
    if not qwen_status().startswith('Запущен'):
        return False
    try:
        with open(PID_FILE, encoding='utf-8') as f:
            pid = f.read().strip()
    except OSError:
        return False
    return pid_alive(pid)


def qwen_api_ok():
    try:
        return requests.get(f'{QWEN_API}/api/status', timeout=API_TIMEOUT_SEC).status_code == 200
    except requests.RequestException:
        return False


def qwen_session_problem():
    """Проверить сессию ДО запуска: иначе Playwright откроет логин-страницу
    и пользователь получит непонятную ошибку через 20 минут."""
    try:
        data = requests.get(f'{QWEN_API}/api/session', timeout=API_TIMEOUT_SEC).json()
    except (requests.RequestException, ValueError) as e:
        return (f'Qwen API недоступен ({e}). '
                'Проверь, запущен ли server.js на порту 3002.')
    if not data.get('active'):
        reason = data.get('reason') or 'нет данных о сессии'
        return (f'🔑 Сессия Qwen истекла ({reason}). '
                'На ПК нужно залогиниться заново: cd qwen-agent && node agent.js --auth')
    return None


def find_new_response(before_files):
    """Самый свежий research_*.txt, которого не было до запуска."""
    if not os.path.isdir(RESPONSES_DIR):
        return None
    best_path, best_mtime = None, -1.0
    for name in os.listdir(RESPONSES_DIR):
        if name in before_files:
            continue
        if not (name.startswith('research_') and name.endswith('.txt')):
            continue
        full = os.path.join(RESPONSES_DIR, name)
        try:
            mtime = os.path.getmtime(full)
        except OSError:
            continue
        if mtime > best_mtime:
            best_path, best_mtime = full, mtime
    return best_path


def start_research(prompt):
    """Запустить исследование.

    Возвращает (before_files, status_mark), где status_mark — mtime статуса
    ДО запуска: по нему отличаем свежий «Ошибка» от старого, оставшегося
    от предыдущего прогона.
    """
    before = set(os.listdir(RESPONSES_DIR)) if os.path.isdir(RESPONSES_DIR) else set()
    status_mark = status_mtime()
    try:
        resp = requests.post(
            f'{QWEN_API}/api/run',
            json={'mode': 'research', 'prompt': prompt},
            timeout=30,
        )
    except requests.RequestException as e:
        raise QwenError(f'Не смог запустить Qwen: {e}')
    if resp.status_code != 200:
        raise QwenError(f'Qwen API вернул {resp.status_code}: {resp.text[:300]}')

    # Дождаться, пока скрипт перезапишет статус: иначе старая «Ошибка»
    # в файле будет принята за текущую.
    ready_by = time.time() + 45
    while time.time() < ready_by:
        if status_mtime() > status_mark and qwen_status().startswith('Запущен'):
            break
        time.sleep(1)

    if not qwen_status().startswith('Запущен'):
        try:
            details = resp.json()
        except ValueError:
            details = resp.text[:300]
        raise QwenError(
            'Qwen не начал исследование (статус не «Запущен»). '
            f'Ответ API: {details}'
        )

    log.info(f'Qwen запущен: {prompt[:80]}')
    return before, status_mark


def wait_research(conn, before_files, status_mark):
    """Ждать файл ответа, продолжая писать heartbeat (иначе бот решит, что ПК выключен)."""
    deadline = time.time() + MAX_WAIT_SEC
    last_hb = time.time()
    last_path, last_size = None, -1

    while time.time() < deadline:
        time.sleep(TICK_SEC)

        if time.time() - last_hb >= HEARTBEAT_SEC:
            try:
                write_heartbeat(conn)
            except psycopg2.Error as e:
                log.warning(f'heartbeat во время ожидания не записан: {e}')
            last_hb = time.time()

        path = find_new_response(before_files)
        if path:
            try:
                size = os.path.getsize(path)
            except OSError:
                size = -1
            if path == last_path and size == last_size:
                return path          # файл перестал расти — читаем
            last_path, last_size = path, size

        status = qwen_status()
        if status.startswith('Ошибка') and status_mtime() > status_mark:
            raise QwenError(f'Qwen вернул ошибку: {status}')
        if status.startswith('Готово') and status_mtime() > status_mark:
            log.info(f'Qwen закончил ({status}), ждём файл ответа')

    path = find_new_response(before_files)
    if path:
        return path
    raise QwenError(
        f'⏱ Qwen не ответил за {MAX_WAIT_SEC // 60} мин. '
        'Проверь на ПК: жива ли сессия, что пишет research-status.txt.'
    )


def read_answer(path):
    """Из research_*.txt берём только текст ответа (после «Ответ:»)."""
    with open(path, encoding='utf-8', errors='replace') as f:
        content = f.read()
    marker = 'Ответ:'
    idx = content.find(marker)
    answer = content[idx + len(marker):].strip() if idx != -1 else content.strip()
    return answer


def handle_task(conn, task_id, text):
    log.info(f'▶ Беру задачу #{task_id}: {text[:80]}')

    problem = qwen_session_problem()
    if problem:
        finish_task(conn, task_id, 'error', problem)
        return

    try:
        before, status_mark = start_research(text)
        path = wait_research(conn, before, status_mark)
        answer = read_answer(path)
    except QwenError as e:
        log.error(f'Задача #{task_id}: {e}')
        finish_task(conn, task_id, 'error', str(e))
        return
    except Exception as e:
        log.exception(f'Задача #{task_id}: непредвиденный сбой')
        finish_task(conn, task_id, 'error', f'Сбой моста: {e}')
        return

    if len(answer) < 50 or 'не удалось извлечь автоматически' in answer.lower():
        finish_task(
            conn, task_id, 'error',
            'Qwen не отдал текст ответа (пустой ответ). Файл: '
            f'{os.path.basename(path)} — проверь debug/ и страницу Qwen на ПК.',
        )
        return

    total = len(answer)
    if total > MAX_RESULT_CHARS:
        answer = (answer[:MAX_RESULT_CHARS].rstrip()
                  + f'\n\n…(обрезано: всего {total} символов, полный текст в файле)')
    answer += f'\n\n📄 {os.path.basename(path)}'

    finish_task(conn, task_id, 'done', answer)
    log.info(f'✅ Задача #{task_id} готова ({total} символов)')


def tick(conn):
    """Один цикл опроса очереди."""
    close_stale_tasks(conn)

    if qwen_busy():
        log.info('Qwen занят предыдущим исследованием — цикл пропущен')
        return
    if not qwen_api_ok():
        log.warning(f'Qwen API {QWEN_API} не отвечает — задачи не беру '
                    '(не запущен server.js?)')
        return

    task = claim_task(conn)
    if not task:
        log.debug('Очередь пуста')
        return
    handle_task(conn, task[0], task[2])


def main():
    if not DB_URL:
        log.error('Нет SUPABASE_KEY (или BRIDGE_DB_URL) в .env — работать не могу')
        return 1

    log.info('🌉 Мост ПК ↔ Supabase ↔ Qwen запущен')
    log.info(f'   Qwen API  : {QWEN_API}')
    log.info(f'   Папка     : {QWEN_DIR}')
    log.info(f'   Опрос     : каждые {POLL_SEC} с, heartbeat каждые {HEARTBEAT_SEC} с')
    log.info(f'   Ждём ответ: до {MAX_WAIT_SEC // 60} мин')

    conn = None
    next_hb = 0.0
    next_poll = 0.0
    try:
        while True:
            try:
                if conn is None or conn.closed:
                    conn = connect_db()
                    log.info('БД подключена')
                    next_hb = 0.0
                if time.time() >= next_hb:
                    write_heartbeat(conn)
                    next_hb = time.time() + HEARTBEAT_SEC
                if time.time() >= next_poll:
                    next_poll = time.time() + POLL_SEC
                    tick(conn)
                time.sleep(TICK_SEC)
            except psycopg2.Error as e:
                log.error(f'БД: {e} — переподключусь через 30 с')
                try:
                    if conn:
                        conn.close()
                except Exception:
                    pass
                conn = None
                time.sleep(30)
    except KeyboardInterrupt:
        log.info('Мост остановлен (Ctrl+C)')
    finally:
        try:
            if conn:
                conn.close()
        except Exception:
            pass
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
