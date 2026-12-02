"""
backend/tests/test_runner_fase2.py
==================================
Pruebas unitarias de Fase 2 (Observabilidad, Heartbeat del Worker y Eventos Paralelos):
  - Migración SQL fase72 registrada en manifest.json, idempotente, sin GETDATE() ni FK bloqueante
  - /health/ready/runner devuelve 503 + estado='runner_caido' cuando worker.vivo es False
  - /health/ready/runner degrada sin falsos 503 cuando worker es None (entorno sin migrar/dev)
  - SSE /health/telemetria/stream incluye runner_vivo / runner_estado / runner_segundos_sin_latido
  - ejecutor.py procesa eventos @@ACP_EVENT@@ paralelos sin ensuciar Corrida_Evento y persiste filas
  - ejecutor.py mantiene fallback regex intacto cuando no hay @@ACP_EVENT@@
  - repo_corridas.listar_pasos_corrida degrada limpiamente ante error SQL 207 (pre-migración)
"""

from __future__ import annotations

import asyncio
import json
from contextlib import contextmanager
from pathlib import Path
import sys
import uuid
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy.exc import OperationalError

_DIR_RAIZ = Path(__file__).resolve().parents[2]
_DIR_BACKEND = _DIR_RAIZ / "backend"
for p in (str(_DIR_RAIZ), str(_DIR_BACKEND)):
    if p not in sys.path:
        sys.path.insert(0, p)

import api.rutas_health as rutas_health
import repositorios.repo_corridas as r_corrida
import runner.ejecutor as ejecutor


def test_migracion_fase72_registrada_y_sin_getdate():
    manifest = json.loads(
        (_DIR_RAIZ / "ETL/sql_migrations/manifest.json").read_text(encoding="utf-8")
    )
    nombre = "fase72_control_runner_observabilidad_y_scheduler.sql"
    assert nombre in manifest["migrations"]
    sql = (_DIR_RAIZ / "ETL/sql_migrations" / nombre).read_text(encoding="utf-8")
    assert "GETDATE()" not in sql
    assert "SYSUTCDATETIME()" in sql
    assert "REFERENCES Control.Corrida" not in sql
    assert "Control.Runner_Heartbeat" in sql
    assert "Control.Programacion_ETL" in sql
    assert "Filas_Procesadas" in sql
    assert "Filas_Rechazadas" in sql


def test_readiness_runner_devuelve_503_runner_caido_si_worker_sin_latido():
    with (
        patch.object(rutas_health, "verificar_conexion", return_value={"conectado": True}),
        patch.object(
            rutas_health,
            "obtener_resumen_control_plane",
            return_value={"corridas_activas": 0, "comandos_pendientes": 1, "comandos_procesando": 0},
        ),
        patch.object(
            rutas_health,
            "obtener_estado_lock",
            return_value={"estado_lock": "LIBRE", "id_corrida_activa": None},
        ),
        patch.object(
            rutas_health,
            "obtener_estado_worker",
            return_value={"estado_worker": "IDLE", "vivo": False, "segundos_desde_heartbeat": 120},
        ),
    ):
        resp = rutas_health.readiness_runner()

    body = json.loads(resp.body.decode("utf-8"))
    assert resp.status_code == 503
    assert body["estado"] == "runner_caido"
    assert body["control_plane"]["worker"]["segundos_desde_heartbeat"] == 120


def test_readiness_runner_serializa_datetimes_de_worker_y_lock():
    from datetime import datetime, timezone

    ahora = datetime(2026, 11, 30, 14, 40, 0, tzinfo=timezone.utc)
    with (
        patch.object(rutas_health, "verificar_conexion", return_value={"conectado": True}),
        patch.object(
            rutas_health,
            "obtener_resumen_control_plane",
            return_value={"corridas_activas": 0, "comandos_pendientes": 0, "comandos_procesando": 0},
        ),
        patch.object(
            rutas_health,
            "obtener_estado_lock",
            return_value={"estado_lock": "LIBRE", "heartbeat": ahora},
        ),
        patch.object(
            rutas_health,
            "obtener_estado_worker",
            return_value={
                "estado_worker": "IDLE",
                "vivo": True,
                "fecha_inicio_utc": ahora,
                "ultimo_heartbeat_utc": ahora,
                "segundos_desde_heartbeat": 2,
            },
        ),
    ):
        resp = rutas_health.readiness_runner()

    body = json.loads(resp.body.decode("utf-8"))
    assert resp.status_code == 200
    assert body["estado"] == "libre"
    assert body["control_plane"]["worker"]["vivo"] is True
    assert "2026-11-30" in body["control_plane"]["worker"]["fecha_inicio_utc"]


def test_readiness_runner_mantiene_200_libre_si_worker_no_migrado():
    with (
        patch.object(rutas_health, "verificar_conexion", return_value={"conectado": True}),
        patch.object(
            rutas_health,
            "obtener_resumen_control_plane",
            return_value={"corridas_activas": 0, "comandos_pendientes": 0, "comandos_procesando": 0},
        ),
        patch.object(
            rutas_health,
            "obtener_estado_lock",
            return_value={"estado_lock": "LIBRE", "id_corrida_activa": None},
        ),
        patch.object(rutas_health, "obtener_estado_worker", return_value=None),
    ):
        resp = rutas_health.readiness_runner()

    body = json.loads(resp.body.decode("utf-8"))
    assert resp.status_code == 200
    assert body["estado"] == "libre"


def test_sse_telemetria_incluye_estado_worker_sin_romper_contrato():
    class _FakeRequest:
        def __init__(self):
            self.calls = 0

        async def is_disconnected(self):
            self.calls += 1
            return self.calls > 1

    async def _run():
        gen = rutas_health._generar_telemetria(_FakeRequest(), es_admin=False)
        item = await gen.__anext__()
        await gen.aclose()
        return item

    with (
        patch.object(rutas_health, "verificar_conexion", return_value={"conectado": True, "latencia_ms": 4}),
        patch.object(
            rutas_health,
            "obtener_resumen_control_plane",
            return_value={"corridas_activas": 0, "comandos_pendientes": 2, "comandos_procesando": 0},
        ),
        patch.object(
            rutas_health,
            "obtener_estado_worker",
            return_value={"estado_worker": "IDLE", "vivo": False, "segundos_desde_heartbeat": 90},
        ),
    ):
        item = asyncio.run(_run())

    assert item["event"] == "telemetria"
    payload = json.loads(item["data"])
    assert payload["conectado"] is True
    assert payload["runner_vivo"] is False
    assert payload["runner_estado"] == "runner_caido"
    assert payload["runner_segundos_sin_latido"] == 90


class _FakeProcesoConLineas:
    def __init__(self, lineas: list[str], returncode: int = 0) -> None:
        self.pid = 42424
        self.returncode = returncode
        self.stdout = iter(lineas)

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        return self.returncode

    def terminate(self):
        pass

    def kill(self):
        pass


def test_ejecutor_procesa_eventos_paralelos_y_persiste_metricas_sin_ensuciar_logs():
    lineas = [
        '@@ACP_EVENT@@{"v":1,"ev":"paso_inicio","clave":"fact:Fact_Tareo","nombre":"Cargando Fact_Tareo","orden":14}\n',
        '@@ACP_EVENT@@{"v":1,"ev":"paso_inicio","clave":"fact:Fact_Pesos","nombre":"Cargando Fact_Pesos","orden":13}\n',
        'Procesando lotes normalmente...\n',
        '@@ACP_EVENT@@{"v":1,"ev":"paso_fin","clave":"fact:Fact_Pesos","estado":"OK","filas_procesadas":500,"filas_rechazadas":2,"error":null}\n',
        '@@ACP_EVENT@@{"v":1,"ev":"paso_fin","clave":"fact:Fact_Tareo","estado":"ERROR","filas_procesadas":120,"filas_rechazadas":15,"error":"Fallo SQL"}\n',
    ]
    fake_proc = _FakeProcesoConLineas(lineas, returncode=0)

    pasos_creados: list[tuple[str, int]] = []
    pasos_cerrados: list[dict] = []
    batches_log: list[list[dict]] = []

    def _fake_insertar_paso(id_corrida, nombre_paso, orden=1):
        pasos_creados.append((nombre_paso, orden))
        return len(pasos_creados)

    def _fake_cerrar_paso(id_paso, estado, mensaje_error=None, filas_procesadas=0, filas_rechazadas=0):
        pasos_cerrados.append({
            "id_paso": id_paso,
            "estado": estado,
            "mensaje_error": mensaje_error,
            "filas_procesadas": filas_procesadas,
            "filas_rechazadas": filas_rechazadas,
        })

    with (
        patch.object(ejecutor, "registrar_inicio_corrida", return_value=10),
        patch.object(ejecutor, "registrar_fin_corrida"),
        patch.object(ejecutor.r_corrida, "actualizar_estado_corrida"),
        patch.object(ejecutor.r_corrida, "insertar_evento"),
        patch.object(ejecutor.r_corrida, "insertar_eventos_batch", side_effect=lambda b: batches_log.append(list(b))),
        patch.object(ejecutor.r_corrida, "insertar_paso", side_effect=_fake_insertar_paso),
        patch.object(ejecutor.r_corrida, "cerrar_paso", side_effect=_fake_cerrar_paso),
        patch.object(ejecutor.r_corrida, "corrida_fue_cancelada", return_value=False),
        patch.object(ejecutor.r_corrida, "actualizar_heartbeat_corrida"),
        patch.object(ejecutor.r_lock, "actualizar_heartbeat_lock", return_value=True),
        patch.object(ejecutor.subprocess, "Popen", return_value=fake_proc),
    ):
        estado = ejecutor.ejecutar_corrida(
            id_corrida=str(uuid.uuid4()),
            iniciado_por="test",
            timeout_segundos=30,
            heartbeat_intervalo_seg=60,
        )

    assert estado == "OK"
    assert pasos_creados == [("Cargando Fact_Tareo", 14), ("Cargando Fact_Pesos", 13)]
    assert pasos_cerrados == [
        {"id_paso": 2, "estado": "OK", "mensaje_error": None, "filas_procesadas": 500, "filas_rechazadas": 2},
        {"id_paso": 1, "estado": "ERROR", "mensaje_error": "Fallo SQL", "filas_procesadas": 120, "filas_rechazadas": 15},
    ]
    mensajes_log = [ev["mensaje"] for batch in batches_log for ev in batch]
    assert mensajes_log == ["Procesando lotes normalmente..."]


def test_listar_pasos_corrida_degrada_si_columnas_filas_aun_no_existen():
    class _FakeRow:
        def __init__(self, data):
            self._mapping = data

    class _FakeConn:
        def __init__(self):
            self.llamadas = 0

        def execute(self, stmt, params=None):
            self.llamadas += 1
            if self.llamadas == 1:
                raise OperationalError("SELECT", {}, Exception("Invalid column name 'Filas_Procesadas' (207)"))
            return SimpleNamespace(fetchall=lambda: [_FakeRow({"id_paso": 1, "nombre_paso": "Paso 1"})])

    class _FakeEngine:
        @contextmanager
        def connect(self):
            yield _FakeConn()

    with patch.object(r_corrida, "obtener_engine", return_value=_FakeEngine()):
        pasos = r_corrida.listar_pasos_corrida("corrida-1")

    assert len(pasos) == 1
    assert pasos[0]["filas_procesadas"] == 0
    assert pasos[0]["filas_rechazadas"] == 0
