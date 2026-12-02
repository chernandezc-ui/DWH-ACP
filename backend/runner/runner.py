"""
runner/runner.py
=================
Proceso separado del web server. Ejecuta corridas ETL de forma controlada.

Arranque:
    python runner/runner.py

O en producción con supervisord / Windows Service.

Ciclo principal:
  1. Espera un comando PENDIENTE en Control.Comando_Ejecucion (poll cada 5s)
  2. Intenta adquirir el lock de Control.Bloqueo_Ejecucion
  3. Si adquiere el lock:
       a. Marca la corrida como EJECUTANDO
       b. Llama a ejecutor.ejecutar_corrida() (bloquea hasta que termina)
       c. Libera el lock
  4. Si no adquiere el lock: espera el siguiente ciclo
  5. Implementa retry: si la corrida falló y max_reintentos > intentos actuales,
     encola un nuevo comando REINTENTAR

Señales de parada:
  - SIGINT (Ctrl+C): termina de forma limpia
  - Archivo runner.stop en el directorio runner/: parada suave entre ciclos
"""

from __future__ import annotations

import os
import signal
import sys
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

_DIR_BACKEND = Path(__file__).resolve().parent.parent
if str(_DIR_BACKEND) not in sys.path:
    sys.path.insert(0, str(_DIR_BACKEND))

from nucleo.logging import configurar_logging, obtener_logger
from nucleo.settings import settings
import repositorios.repo_corridas as r_corrida
import repositorios.repo_locks as r_lock
import repositorios.repo_comandos as r_cmd
import repositorios.repo_programaciones as r_prog
from runner.ejecutor import ejecutar_corrida

configurar_logging()
log = obtener_logger("runner")

_STOP_FILE    = Path(__file__).parent / "runner.stop"
_POLL_COLA_COMANDOS_SEG   = 1      # Segundos entre polls (antes 5s)
_LOCK_TTL_VENCIMIENTO_SEG = 120    # Segundos antes de considerar lock muerto
_WORKER_HEARTBEAT_SEG     = 15     # Latido independiente de liveness del worker
_SCHEDULER_POLL_SEG       = 15     # Evaluación de Control.Programacion_ETL en hilo propio
_PURGA_HORA_LOCAL_MIN     = 3      # Purga diaria automática a partir de las 03:00 hora Lima

_continuar = True
_EVENTO_PARADA = threading.Event()
_ESTADO_WORKER_LOCK = threading.Lock()
_ESTADO_WORKER_ACTUAL: str = "IDLE"
_CORRIDA_ACTIVA_ID: str | None = None
_ULTIMA_PURGA_FECHA_LOCAL: str | None = None


def _actualizar_estado_worker_local(estado: str, id_corrida: str | None = None) -> None:
    global _ESTADO_WORKER_ACTUAL, _CORRIDA_ACTIVA_ID
    with _ESTADO_WORKER_LOCK:
        _ESTADO_WORKER_ACTUAL = estado
        _CORRIDA_ACTIVA_ID = id_corrida
    r_lock.actualizar_heartbeat_worker(
        estado_worker=estado,
        id_corrida_activa=id_corrida,
    )


def _bucle_heartbeat_worker(intervalo_seg: float = _WORKER_HEARTBEAT_SEG) -> None:
    """
    Hilo daemon independiente que publica liveness del worker cada 15s,
    incluso mientras el hilo principal ejecuta un ETL largo o espera backoff.
    """
    while not _EVENTO_PARADA.wait(intervalo_seg):
        with _ESTADO_WORKER_LOCK:
            estado = _ESTADO_WORKER_ACTUAL
            id_corrida = _CORRIDA_ACTIVA_ID
        r_lock.actualizar_heartbeat_worker(
            estado_worker=estado,
            id_corrida_activa=id_corrida,
        )


def _intentar_purga_diaria(ahora_utc: datetime | None = None) -> bool:
    """
    Ejecuta Control.sp_Purgar_Historial_Control una vez al día (a partir de las
    03:00 hora America/Lima) y solo cuando el runner está IDLE para no competir
    con corridas ETL activas.
    """
    global _ULTIMA_PURGA_FECHA_LOCAL
    with _ESTADO_WORKER_LOCK:
        if _ESTADO_WORKER_ACTUAL != "IDLE":
            return False

    tz_lima = r_prog._obtener_tz("America/Lima")
    ref = ahora_utc or datetime.now(tz=timezone.utc)
    if ref.tzinfo is None:
        ref = ref.replace(tzinfo=timezone.utc)
    ahora_local = ref.astimezone(tz_lima)
    hoy_str = ahora_local.strftime("%Y-%m-%d")

    if ahora_local.hour < _PURGA_HORA_LOCAL_MIN or _ULTIMA_PURGA_FECHA_LOCAL == hoy_str:
        return False

    resultado = r_corrida.ejecutar_purga_historial_control()
    _ULTIMA_PURGA_FECHA_LOCAL = hoy_str
    if resultado is not None:
        log.info("[PURGA] Purga diaria automática completada", extra={"resultado": resultado})
        return True
    return False


def _bucle_scheduler(intervalo_seg: float = _SCHEDULER_POLL_SEG) -> None:
    """
    Hilo daemon independiente que evalúa Control.Programacion_ETL cada 15s,
    incluso mientras el hilo principal ejecuta un ETL largo (respeta Evitar_Solapamiento),
    y dispara la purga diaria automática de Control.* en horario de baja carga.
    """
    while not _EVENTO_PARADA.wait(intervalo_seg):
        try:
            r_prog.procesar_programaciones_vencidas()
            _intentar_purga_diaria()
        except Exception:
            log.warning("[SCHEDULER] Error inesperado en hilo scheduler", exc_info=True)


def _detener(sig, frame):  # type: ignore
    global _continuar
    log.info("[RUNNER] Señal de parada recibida (sig=%s).", sig)
    _continuar = False
    _EVENTO_PARADA.set()


signal.signal(signal.SIGINT,  _detener)
signal.signal(signal.SIGTERM, _detener)
if hasattr(signal, "SIGBREAK"):
    signal.signal(signal.SIGBREAK, _detener)


def _esperar_interrumpible(segundos: float) -> bool:
    """
    Espera hasta `segundos` pudiendo interrumpirse de inmediato por señal de parada
    o por aparición del archivo sentinel `runner.stop`.
    Retorna True si completó la espera normalmente, False si se pidió detener.
    """
    fin = time.monotonic() + max(0.0, segundos)
    while _continuar and not _EVENTO_PARADA.is_set():
        if _STOP_FILE.exists():
            log.info("[RUNNER] Archivo runner.stop detectado durante espera.")
            _STOP_FILE.unlink(missing_ok=True)
            _EVENTO_PARADA.set()
            return False
        restante = fin - time.monotonic()
        if restante <= 0:
            return True
        if _EVENTO_PARADA.wait(timeout=min(1.0, restante)):
            return False
    return False


def _procesar_comando(cmd: dict) -> None:
    """
    Ejecuta un comando tomado de la cola.
    Gestiona el ciclo completo: lock → ejecución → retry → liberación.
    """
    id_corrida   = cmd["ID_Corrida"]
    id_comando   = cmd["ID_Comando"]
    iniciado_por = cmd["Iniciado_Por"]
    comentario   = cmd.get("Comentario")
    max_ret      = int(cmd["Max_Reintentos"] or 0)
    timeout      = int(cmd["Timeout_Seg"]    or 3600)

    log.info("[RUNNER] Tomando comando", extra={
        "id_corrida": id_corrida, "id_comando": id_comando
    })

    # ── Lock de concurrencia ──────────────────────────────────────────────────
    if not r_lock.adquirir_lock(id_corrida, timeout_lock_seg=_LOCK_TTL_VENCIMIENTO_SEG):
        bloqueo = r_lock.lock_activo()
        log.info(
            "[RUNNER] Lock ocupado por otra corrida — reencolando comando",
            extra={"id_corrida": id_corrida, "id_comando": id_comando, "bloqueo": bloqueo},
        )
        r_cmd.reencolar_comando(id_comando, "Lock ocupado por otra corrida; reencolado.")
        _esperar_interrumpible(_POLL_COLA_COMANDOS_SEG)
        return

    try:
        _actualizar_estado_worker_local("EJECUTANDO", id_corrida)
        estado = ejecutar_corrida(
            id_corrida=id_corrida,
            iniciado_por=iniciado_por,
            comentario=comentario,
            timeout_segundos=timeout,
            evento_parada=_EVENTO_PARADA,
        )
    finally:
        r_lock.liberar_lock(id_corrida)
        _actualizar_estado_worker_local("IDLE", None)

    r_cmd.marcar_comando(id_comando, "PROCESADO")

    # ── Retry automático ──────────────────────────────────────────────────────
    if estado == "ERROR" and max_ret > 0 and _continuar and not _EVENTO_PARADA.is_set():
        corrida = r_corrida.obtener_corrida(id_corrida)
        intento_actual = max(1, int((corrida or {}).get("intento_numero") or 1))
        if intento_actual <= max_ret:
            # Backoff exponencial interrumpible: 30s, 60s, 120s, ... máx 5 min
            backoff_seg = min(30 * (2 ** max(0, intento_actual - 1)), 300)
            siguiente_intento = intento_actual + 1
            log.info(
                "[RUNNER] Reintento en %ds (intento %d)",
                backoff_seg,
                siguiente_intento,
            )
            if not _esperar_interrumpible(backoff_seg):
                log.info("[RUNNER] Reintento cancelado por parada del runner.")
                return
            nuevo_id = str(uuid.uuid4())
            log.info(
                "[RUNNER] Encolando reintento",
                extra={
                    "id_corrida_anterior": id_corrida,
                    "id_corrida_nueva": nuevo_id,
                    "intento": siguiente_intento,
                },
            )
            comentario_reintento = (corrida or {}).get("comentario") or comentario
            try:
                r_corrida.insertar_corrida(
                    id_corrida=nuevo_id,
                    iniciado_por=iniciado_por,
                    comentario=comentario_reintento,
                    max_reintentos=max_ret,
                    timeout_segundos=timeout,
                    intento_numero=siguiente_intento,
                )
                r_cmd.encolar_comando(
                    id_corrida=nuevo_id,
                    iniciado_por=iniciado_por,
                    tipo_comando="REINTENTAR",
                    comentario=comentario_reintento,
                    max_reintentos=max(0, max_ret - 1),
                    timeout_seg=timeout,
                )
            except Exception:
                log.exception("[RUNNER] No se pudo encolar reintento")


def _limpiar_corridas_huerfanas() -> None:
    """
    Auto-recuperación al arranque del runner (todo en reloj único SYSUTCDATETIME):
      1. Libera lock vencido si existe.
      2. Marca como TIMEOUT las corridas en EJECUTANDO sin heartbeat válido.
      3. Reconcilia comandos atascados en PROCESANDO tras una caída previa.
    """
    try:
        lock_liberado = r_lock.limpiar_lock_vencido(timeout_lock_seg=_LOCK_TTL_VENCIMIENTO_SEG)
        if lock_liberado:
            log.warning(
                "[RUNNER] Lock vencido liberado automáticamente al arrancar",
                extra={"id_corrida": lock_liberado},
            )

        huerfanas = r_corrida.marcar_corridas_huerfanas_timeout(
            timeout_seg=_LOCK_TTL_VENCIMIENTO_SEG
        )
        for id_c in huerfanas:
            log.warning(
                "[RUNNER] Corrida huérfana marcada TIMEOUT",
                extra={"id_corrida": id_c},
            )

        reconciliados = r_cmd.recuperar_comandos_huerfanos(
            timeout_seg=_LOCK_TTL_VENCIMIENTO_SEG
        )
        if reconciliados > 0:
            log.warning(
                "[RUNNER] Comandos huérfanos reconciliados al arrancar",
                extra={"cantidad": reconciliados},
            )
    except Exception as exc:
        log.error("[RUNNER] Error en auto-recuperación al arranque", extra={"error": str(exc)})


def _ciclo_principal() -> None:
    log.info("[RUNNER] Iniciando. PID=%d", os.getpid())

    _limpiar_corridas_huerfanas()
    _actualizar_estado_worker_local("IDLE", None)

    hilo_worker_hb = threading.Thread(
        target=_bucle_heartbeat_worker,
        args=(_WORKER_HEARTBEAT_SEG,),
        daemon=True,
        name="runner-worker-hb",
    )
    hilo_worker_hb.start()

    hilo_scheduler = threading.Thread(
        target=_bucle_scheduler,
        args=(_SCHEDULER_POLL_SEG,),
        daemon=True,
        name="runner-scheduler",
    )
    hilo_scheduler.start()

    try:
        while _continuar and not _EVENTO_PARADA.is_set():
            # Parada suave vía archivo sentinel
            if _STOP_FILE.exists():
                log.info("[RUNNER] Archivo runner.stop detectado. Deteniendo.")
                _STOP_FILE.unlink(missing_ok=True)
                _EVENTO_PARADA.set()
                break

            cmd = r_cmd.tomar_comando_pendiente()
            if cmd is None:
                _EVENTO_PARADA.wait(_POLL_COLA_COMANDOS_SEG)
                continue

            try:
                _procesar_comando(cmd)
            except Exception:
                log.exception("[RUNNER] Error inesperado procesando comando",
                              extra={"cmd": cmd})
                r_cmd.marcar_comando(
                    int(cmd.get("ID_Comando", -1)),
                    "ERROR_COLA",
                    "Excepción inesperada en el runner.",
                )
    finally:
        _EVENTO_PARADA.set()
        hilo_worker_hb.join(timeout=3.0)
        hilo_scheduler.join(timeout=3.0)
        r_lock.marcar_worker_detenido()
        log.info("[RUNNER] Terminado limpiamente.")


if __name__ == "__main__":
    _ciclo_principal()
