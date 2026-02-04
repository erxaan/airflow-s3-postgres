"""Telegram уведомления для Airflow DAG"""

from __future__ import annotations

import os
import time
import logging
from typing import Any
from datetime import datetime

import requests

logger = logging.getLogger(__name__)

TELEGRAM_TOKEN = os.environ.get('TELEGRAM_BOT_TOKEN', '')
TELEGRAM_CHAT = os.environ.get('TELEGRAM_CHAT_ID', '')
RETRY_INTERVALS = [1, 60, 600]


def send_message(text: str) -> bool:
    """отправить сообщение в telegram с повторными попытками"""
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT:
        logger.warning("Telegram не настроен (TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID)")
        return False
    
    for interval in RETRY_INTERVALS:
        try:
            resp = requests.post(
                f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
                json={'chat_id': TELEGRAM_CHAT, 'text': text, 'parse_mode': 'HTML'},
                timeout=10
            )
            resp.raise_for_status()
            return True
        except Exception as e:
            logger.error(f"Telegram ошибка: {e}, retry через {interval}s")
            time.sleep(interval)
    
    return False


def _format_date(dt: datetime | None) -> str:
    """форматировать дату"""
    return dt.strftime("%Y-%m-%d %H:%M:%S") if dt else ""


def on_success_callback(ctx: dict[str, Any]) -> None:
    """callback при успешном выполнении DAG"""
    dag = ctx.get('dag')
    ti = ctx.get('task_instance')
    
    dag_id = dag.dag_id if dag else 'Unknown'
    exec_date = _format_date(ctx.get('execution_date'))
    
    extra = ""
    if ti and dag_id == 'etl_s3_to_postgres':
        file_name = ti.xcom_pull(task_ids='get_unprocessed_file', key='file_name')
        rows = ti.xcom_pull(task_ids='download_and_read', key='rows')
        if file_name:
            extra = f"\n📁 Файл: {file_name}"
        if rows:
            extra += f"\n📊 Загружено строк: {rows}"
    
    elif ti and dag_id == 'dq_check':
        result = ti.xcom_pull(task_ids='compare_and_save', key='result')
        if result:
            status = "✅ PASSED" if result.get('valid') else "❌ FAILED"
            extra = f"\n📁 Файл: {result.get('file')}"
            extra += f"\n📊 Источник: {result.get('source')} строк"
            extra += f"\n📊 Загружено: {result.get('loaded')} строк"
            extra += f"\n🔍 Результат: {status}"
    
    msg = f"""✅ <b>DAG выполнен успешно</b>

<b>DAG:</b> {dag_id}
<b>Дата:</b> {exec_date}{extra}"""
    
    send_message(msg)


def on_failure_callback(ctx: dict[str, Any]) -> None:
    """callback при ошибке выполнения задачи"""
    dag = ctx.get('dag')
    ti = ctx.get('task_instance')
    
    dag_id = dag.dag_id if dag else 'Unknown'
    task_id = ti.task_id if ti else 'Unknown'
    exec_date = _format_date(ctx.get('execution_date'))
    log_url = ti.log_url if ti else ''
    error = str(ctx.get('exception', 'Unknown error'))[:500]
    
    msg = f"""❌ <b>Ошибка в DAG</b>

<b>DAG:</b> {dag_id}
<b>Task:</b> {task_id}
<b>Дата:</b> {exec_date}
<b>Лог:</b> {log_url}

<b>Ошибка:</b>
<pre>{error}</pre>"""
    
    send_message(msg)
