"""
backend/tests/test_runner_fase1.py
==================================
Pruebas unitarias de blindaje Fase 1 del Runner ETL:
  - Unificación de reloj a SYSUTCDATETIME() (sin mezcla GETDATE()/datetime.now())
  - Fencing ante pérdida de ownership del lock
  - Propagación de señal de parada al subproceso activo
  - Reencolado FIFO cuando el lock está ocupado
  - Retry con UUID válido (<=36 chars), intento_numero incremental y backoff interrumpible
  - Auto-recuperación al arranque (lock vencido + corridas huérfanas + comandos huérfanos)
  - SSE no bloqueante y sanitización en rutas_health
  - Rotación real de logs en acp_start
"""

from __future__ import annotations

import asyncio
import io
import json
import logging.handlers
from pathlib import Path
import sys
import threading
import time
import uuid
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

_DIR_RAIZ = Path(__file__).resolve().parents[2]
_DIR_BACKEND = _DIR_RAIZ / "backend"
for p in (str(_DIR_RAIZ), str(_DIR_BACKEND)):
    if p not in sys.path:
        sys.path.insert(0, p)

import repositorios.repo_comandos as r_cmd
import repositorios.repo_corridas as r_corrida
import repositorios.repo_locks as r_lock
import runner.ejecutor as ejecutor
import runner.runner as runner_mod
import api.rutas_health as rutas_health
import acp_start


# ── 1. Unificación de reloj en SQL ────────────────────────────────────────────

def test_repos_control_plane_usan_sysutcdatetime_sin_getdate():
    for rel in (
        "backend/repositorios/repo_locks.py",
        "backend/repositorios/repo_comandos.py",
        "backend/repositorios/repo_corridas.py",
    ):
        src = (_DIR_RAIZ / rel).read_text(encoding="utf-8")
        assert "GETDATE()" not in src, f"{rel} aún contiene GETDATE()"
        assert "SYSUTCDATETIME()" in src, f"{rel} debe usar SYSUTCDATETIME()"


def test_actualizar_heartbeat_lock_retorna_false_cuando_pierde_ownership():
    class _FakeConn:
        def execute(self, stmt, params=None):
            return SimpleNamespace(rowcount=0)

    class _FakeEngine:
        @contextmanager
        def begin(self):
            yield _FakeConn()

    with patch.object(r_lock, "obtener_engine", return_value=_FakeEngine()):
        assert r_lock.actualizar_heartbeat_lock(id_corrida="corrida-1") is False


def test_actualizar_heartbeat_lock_retorna_true_cuando_mantiene_ownership():
    class _FakeConn:
        def execute(self, stmt, params=None):
            return SimpleNamespace(rowcount=1)

    class _FakeEngine:
        @contextmanager
        def begin(self):
            yield _FakeConn()

    with patch.object(r_lock, "obtener_engine", return_value=_FakeEngine()):
        assert r_lock.actualizar_heartbeat_lock(id_corrida="corrida-1") is True


# ── 2. Fencing y apagado limpio en ejecutor ───────────────────────────────────

def test_heartbeat_segundo_plano_activa_fencing_al_perder_lock():
    detener = threading.Event()
    lock_perdido = threading.Event()

    with (
        patch.object(ejecutor.r_corrida, "actualizar_heartbeat_corrida"),
        patch.object(ejecutor.r_lock, "actualizar_heartbeat_lock", return_value=False),
    ):
        t = threading.Thread(
            target=ejecutor._bucle_heartbeat_segundo_plano,
            args=("corrida-abc", 1234, 0.01, detener, lock_perdido),
            daemon=True,
        )
        t.start()
        assert lock_perdido.wait(timeout=2.0), "Debió activar lock_perdido al recibir False"
        detener.set()
        t.join(timeout=2.0)


class _FakeProcesoColgado:
    """Simula un subproceso que bloquea stdout hasta que es terminado."""

    def __init__(self) -> None:
        self.pid = 99999
        self.returncode: int | None = None
        self._terminado = threading.Event()
        self.stdout = self._iter_stdout()

    def _iter_stdout(self):
        self._terminado.wait(timeout=5.0)
        if False:
            yield ""

    def poll(self):
        return self.returncode

    def terminate(self):
        self.returncode = -15
        self._terminado.set()

    def kill(self):
        self.returncode = -9
        self._terminado.set()

    def wait(self, timeout=None):
        self._terminado.wait(timeout=timeout)
        return self.returncode


def test_ejecutar_corrida_aborta_cuando_evento_parada_se_activa():
    fake_proc = _FakeProcesoColgado()
    evento_parada = threading.Event()

    def _disparar_parada():
        time.sleep(0.05)
        evento_parada.set()

    hilo = threading.Thread(target=_disparar_parada, daemon=True)
    hilo.start()

    with (
        patch.object(ejecutor, "registrar_inicio_corrida", return_value=42),
        patch.object(ejecutor, "registrar_fin_corrida"),
        patch.object(ejecutor.r_corrida, "actualizar_estado_corrida"),
        patch.object(ejecutor.r_corrida, "insertar_evento"),
        patch.object(ejecutor.r_corrida, "insertar_eventos_batch"),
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
            evento_parada=evento_parada,
            cancel_check_intervalo_seg=60,
        )

    hilo.join(timeout=2.0)
    assert estado == "CANCELADO"
    assert fake_proc.returncode is not None


def test_ejecutar_corrida_aborta_por_fencing_si_pierde_lock():
    fake_proc = _FakeProcesoColgado()

    with (
        patch.object(ejecutor, "registrar_inicio_corrida", return_value=42),
        patch.object(ejecutor, "registrar_fin_corrida"),
        patch.object(ejecutor.r_corrida, "actualizar_estado_corrida"),
        patch.object(ejecutor.r_corrida, "insertar_evento"),
        patch.object(ejecutor.r_corrida, "insertar_eventos_batch"),
        patch.object(ejecutor.r_corrida, "corrida_fue_cancelada", return_value=False),
        patch.object(ejecutor.r_corrida, "actualizar_heartbeat_corrida"),
        patch.object(ejecutor.r_lock, "actualizar_heartbeat_lock", return_value=False),
        patch.object(ejecutor.subprocess, "Popen", return_value=fake_proc),
    ):
        estado = ejecutor.ejecutar_corrida(
            id_corrida=str(uuid.uuid4()),
            iniciado_por="test",
            timeout_segundos=30,
            heartbeat_intervalo_seg=0.02,
            cancel_check_intervalo_seg=60,
        )

    assert estado == "ERROR"
    assert fake_proc.returncode is not None


# ── 3. Reencolado FIFO, Retry UUID y Auto-recuperación en runner.py ──────────

def test_procesar_comando_reencola_cuando_lock_esta_ocupado():
    cmd = {
        "ID_Comando": 77,
        "ID_Corrida": str(uuid.uuid4()),
        "Iniciado_Por": "operador",
        "Comentario": None,
        "Max_Reintentos": 0,
        "Timeout_Seg": 3600,
    }
    with (
        patch.object(runner_mod.r_lock, "adquirir_lock", return_value=False),
        patch.object(runner_mod.r_lock, "lock_activo", return_value={"ID_Corrida_Activa": "otra"}),
        patch.object(runner_mod.r_cmd, "reencolar_comando") as mock_reencolar,
        patch.object(runner_mod.r_cmd, "marcar_comando") as mock_marcar,
        patch.object(runner_mod.r_corrida, "actualizar_estado_corrida") as mock_estado,
        patch.object(runner_mod, "_esperar_interrumpible", return_value=True),
    ):
        runner_mod._procesar_comando(cmd)

    mock_reencolar.assert_called_once()
    mock_marcar.assert_not_called()
    mock_estado.assert_not_called()


def test_procesar_comando_retry_genera_uuid_valido_e_incrementa_intento():
    id_original = str(uuid.uuid4())
    cmd = {
        "ID_Comando": 88,
        "ID_Corrida": id_original,
        "Iniciado_Por": "operador",
        "Comentario": "prueba",
        "Max_Reintentos": 2,
        "Timeout_Seg": 1800,
    }
    runner_mod._continuar = True
    runner_mod._EVENTO_PARADA.clear()

    with (
        patch.object(runner_mod.r_lock, "adquirir_lock", return_value=True),
        patch.object(runner_mod.r_lock, "liberar_lock"),
        patch.object(runner_mod.r_lock, "actualizar_heartbeat_worker", return_value=True),
        patch.object(runner_mod, "ejecutar_corrida", return_value="ERROR"),
        patch.object(runner_mod.r_cmd, "marcar_comando"),
        patch.object(
            runner_mod.r_corrida,
            "obtener_corrida",
            return_value={"intento_numero": 1, "comentario": "prueba"},
        ),
        patch.object(runner_mod, "_esperar_interrumpible", return_value=True),
        patch.object(runner_mod.r_corrida, "insertar_corrida") as mock_ins_corrida,
        patch.object(runner_mod.r_cmd, "encolar_comando") as mock_encolar,
    ):
        runner_mod._procesar_comando(cmd)

    mock_ins_corrida.assert_called_once()
    kwargs = mock_ins_corrida.call_args.kwargs
    nuevo_id = kwargs["id_corrida"]
    assert len(nuevo_id) == 36
    assert nuevo_id != id_original
    uuid.UUID(nuevo_id)  # valida formato UUID estándar
    assert kwargs["intento_numero"] == 2
    mock_encolar.assert_called_once()
    assert mock_encolar.call_args.kwargs["max_reintentos"] == 1


def test_esperar_interrumpible_responde_de_inmediato_a_evento_parada():
    runner_mod._continuar = True
    runner_mod._EVENTO_PARADA.clear()

    def _parar():
        time.sleep(0.05)
        runner_mod._EVENTO_PARADA.set()

    t = threading.Thread(target=_parar, daemon=True)
    t.start()
    inicio = time.monotonic()
    completado = runner_mod._esperar_interrumpible(30.0)
    transcurrido = time.monotonic() - inicio
    t.join(timeout=2.0)

    runner_mod._EVENTO_PARADA.clear()
    assert completado is False
    assert transcurrido < 2.0


def test_limpiar_corridas_huerfanas_ejecuta_reconciliacion_completa():
    with (
        patch.object(runner_mod.r_lock, "limpiar_lock_vencido", return_value="c-lock") as m_lock,
        patch.object(runner_mod.r_corrida, "marcar_corridas_huerfanas_timeout", return_value=["c-1"]) as m_corr,
        patch.object(runner_mod.r_cmd, "recuperar_comandos_huerfanos", return_value=2) as m_cmd,
    ):
        runner_mod._limpiar_corridas_huerfanas()

    m_lock.assert_called_once()
    m_corr.assert_called_once()
    m_cmd.assert_called_once()


# ── 4. Health SSE no bloqueante y sanitización /health/lock ───────────────────

def test_estado_lock_no_expone_version_sql():
    with (
        patch.object(
            rutas_health,
            "verificar_conexion",
            return_value={"conectado": True, "latencia_ms": 5, "version": "SQL Server 2022 SECRET"},
        ),
        patch.object(
            rutas_health,
            "obtener_estado_lock",
            return_value={"estado_lock": "LIBRE", "id_corrida_activa": None},
        ),
    ):
        resp = rutas_health.estado_lock()

    body = json.loads(resp.body.decode("utf-8"))
    assert resp.status_code == 200
    assert "version" not in body["base_datos"]


def test_generar_calidad_serializa_error_como_json_valido():
    class _FakeRequest:
        def __init__(self):
            self.calls = 0

        async def is_disconnected(self):
            self.calls += 1
            return self.calls > 1

    async def _run():
        gen = rutas_health._generar_calidad(_FakeRequest())
        item = await gen.__anext__()
        await gen.aclose()
        return item

    with patch.object(
        rutas_health,
        "obtener_resumen_calidad_hoy",
        side_effect=RuntimeError('fallo con "comillas" y \n salto'),
    ):
        item = asyncio.run(_run())

    assert item["event"] == "error"
    parsed = json.loads(item["data"])
    assert "comillas" in parsed["error"]


# ── 5. Rotación real de logs en acp_start ─────────────────────────────────────

def test_bombear_salida_a_log_rota_archivo_por_tamano(tmp_path):
    ruta_log = tmp_path / "runner.stdout.log"
    handler = logging.handlers.RotatingFileHandler(
        filename=ruta_log,
        maxBytes=120,
        backupCount=3,
        encoding="utf-8",
    )
    handler.setFormatter(logging.Formatter("%(message)s"))
    stream = io.StringIO("\n".join(f"linea-{i}-" + ("x" * 40) for i in range(10)) + "\n")

    try:
        acp_start._bombear_salida_a_log(stream, handler)
    finally:
        handler.close()

    assert ruta_log.exists()
    assert (tmp_path / "runner.stdout.log.1").exists(), "RotatingFileHandler debió rotar al superar maxBytes"
