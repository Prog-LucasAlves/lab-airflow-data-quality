from datetime import datetime, timezone
import os

import psycopg2
from psycopg2.extras import execute_values
import requests
from soda.scan import Scan

from include.etl import DB_CONFIG


def _ensure_dq_table(cur):
    cur.execute("""
        CREATE TABLE IF NOT EXISTS dq_scan_results (
            id SERIAL PRIMARY KEY,
            scan_time TIMESTAMP WITH TIME ZONE NOT NULL,
            dag_run_id VARCHAR(120),
            layer VARCHAR(20) NOT NULL,
            table_name VARCHAR(100),
            check_name TEXT NOT NULL,
            outcome VARCHAR(20) NOT NULL,
            metric_value TEXT,
            diagnostics TEXT
        );
    """)


def _send_webhook_alert(layer: str, fail_text: str, dag_run_id: str | None = None):
    """Envia alerta opcional para Discord/Slack quando ALERT_WEBHOOK_URL estiver definida."""
    webhook_url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
    if not webhook_url:
        return

    summary = (
        f"🚨 **Circuit Breaker acionado (Soda Core)**\n"
        f"• Camada: `{layer}`\n"
        f"• DAG Run: `{dag_run_id or 'manual'}`\n"
        f"• Falhas:\n```{fail_text[:1200]}```"
    )
    payload = {"content": summary} if "discord" in webhook_url.lower() else {"text": summary}
    try:
        resp = requests.post(webhook_url, json=payload, timeout=10)
        resp.raise_for_status()
        print(f"Alerta enviado via webhook ({resp.status_code}).")
    except Exception as exc:
        print(f"Aviso: falha ao enviar alerta via webhook: {exc}")


def run_soda_check(layer: str, checks_path: str, dag_run_id: str | None = None, **_kwargs):
    """Executa um scan do Soda Core, grava os resultados em dq_scan_results e aciona o Circuit Breaker em falha."""
    scan = Scan()
    scan.set_data_source_name("analytics_dw")
    scan.add_configuration_yaml_file("/opt/airflow/soda/configuration.yml")
    scan.add_sodacl_yaml_file(checks_path)
    scan.set_scan_definition_name(f"weather_dq_{layer}")

    exit_code = scan.execute()
    logs = scan.get_logs_text()
    print(logs)

    scan_results = scan.get_scan_results() or {}
    checks = scan_results.get("checks", [])
    scan_time = datetime.now(timezone.utc)

    rows = []
    for chk in checks:
        outcome = str(chk.get("outcome", "unknown")).upper()
        table_name = chk.get("table")
        check_name = chk.get("name") or chk.get("definition") or "check"
        diagnostics = chk.get("diagnostics") or {}
        metric_val = diagnostics.get("value")
        diag_str = str(diagnostics) if diagnostics else None
        rows.append(
            (
                scan_time,
                dag_run_id,
                layer,
                table_name,
                check_name,
                outcome,
                None if metric_val is None else str(metric_val),
                diag_str,
            )
        )

    with psycopg2.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cur:
            _ensure_dq_table(cur)
            if rows:
                execute_values(
                    cur,
                    """
                    INSERT INTO dq_scan_results (
                        scan_time, dag_run_id, layer, table_name,
                        check_name, outcome, metric_value, diagnostics
                    )
                    VALUES %s
                    """,
                    rows,
                )
        conn.commit()

    if exit_code != 0:
        fail_text = scan.get_checks_fail_text() or f"exit_code={exit_code}"
        _send_webhook_alert(layer=layer, fail_text=fail_text, dag_run_id=dag_run_id)
        raise ValueError(f"Circuit Breaker acionado na camada '{layer}': {fail_text}")
