"""
runner/ejecutor.py
==================
Ejecutor de un subproceso pipeline.py para una corrida específica.

Responsabilidades:
  - Lanzar pipeline.py como subprocess
  - Capturar stdout/stderr línea a línea
  - Persistir cada línea en Control.Corrida_Evento (no en memoria)
  - Publicar heartbeats periódicos al lock y a la corrida
  - Detectar cancelación en cada ciclo de heartbeat
  - Registrar inicio y fin en Auditoria.Log_Carga
  - Retornar el estado final (OK | ERROR | CANCELADO | TIMEOUT)
"""

from __future__ import annotations
import json
import os
import queue
import re
import sys
import subprocess
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from nucleo.etl_argumentos import construir_argumentos_pipeline, deserializar_comentario_etl
from nucleo.auditoria import registrar_inicio_corrida, registrar_fin_corrida
from nucleo.logging import obtener_logger
from servicios.event_bus import EventBus
import repositorios.repo_corridas as r_corrida
import repositorios.repo_locks as r_lock

log = obtener_logger(__name__)

EstadoFinal = Literal["OK", "ERROR", "CANCELADO", "TIMEOUT"]

_DIR_ETL = Path(__file__).resolve().parents[2] / "ETL"
_SCRIPT  = _DIR_ETL / "pipeline.py"
_PREFIJO_EVENTO = "@@ACP_EVENT@@"
_CLAVE_REGEX = "__regex__"
_PATRON_PASO = re.compile(r"\[(?P<orden>\d+)/(?:\d+)\]\s+(?P<descripcion>.+?)\s*$")
_PATRON_ERROR = re.compile(r"ERROR(?:\s+en\s+(?P<objetivo>[^:]+))?:\s*(?P<detalle>.+)$")
_RE_METRICAS = re.compile(
    r"(\d[\d\s]*)\s+(?:leidos?|procesados?)"
    r".*?(\d[\d\s]*)\s+(?:rechazados?|errores?)",
    re.IGNORECASE,
)
# Tiempo máximo por paso individual del pipeline sin producir output.
_TIMEOUT_PASO_SEGUNDOS = 600
# Límite de líneas en memoria si SQL Server se degrada (aplica backpressure al pipe).
_MAX_COLA_STDOUT = 5000
# Intervalo por defecto para verificar cancelación en BD (mucho más ágil que el heartbeat de 30s).
_INTERVALO_CHECK_CANCELACION_SEG = 3.0


@dataclass
class _PasoActivo:
    id_paso: int
    nombre_paso: str
    orden: int
    cerrado: bool = False


def _resolver_python() -> str:
    """El ETL usa exactamente el intérprete y dependencias del runner."""
    return sys.executable


def _normalizar_nombre_paso(descripcion: str) -> str:
    return descripcion.strip().rstrip(".").strip()


_RE_ANSI = re.compile(r'\x1b\[.*?m')

def _limpiar_color(linea: str) -> str:
    """Elimina los códigos de escape ANSI de una cadena."""
    return _RE_ANSI.sub('', linea)


def _extraer_inicio_paso(linea: str) -> tuple[int, str] | None:
    coincidencia = _PATRON_PASO.search(linea.strip())
    if not coincidencia:
        return None
    return (
        int(coincidencia.group("orden")),
        _normalizar_nombre_paso(coincidencia.group("descripcion")),
    )


def _linea_es_error_de_paso(linea: str, paso_activo: _PasoActivo | None) -> tuple[bool, str | None]:
    coincidencia = _PATRON_ERROR.search(linea.strip())
    if not coincidencia:
        return False, None

    objetivo = (coincidencia.group("objetivo") or "").strip()
    if paso_activo is None or not objetivo:
        return True, linea.strip()
    if objetivo in paso_activo.nombre_paso:
        return True, linea.strip()
    return False, None


def _parsear_evento_estructurado(linea: str) -> dict | None:
    """
    Parsea una línea con prefijo @@ACP_EVENT@@{...} emitida por pipeline.py.
    Retorna el dict validado o None si la línea no es un evento estructurado válido.
    """
    if not linea.startswith(_PREFIJO_EVENTO):
        return None
    raw_json = linea[len(_PREFIJO_EVENTO):].strip()
    if not raw_json:
        return None
    try:
        data = json.loads(raw_json)
    except (ValueError, TypeError):
        return None
    if not isinstance(data, dict):
        return None
    if data.get("ev") not in ("paso_inicio", "paso_fin") or not data.get("clave"):
        return None
    return data


def _cerrar_paso_activo(
    paso_activo: _PasoActivo | None,
    *,
    estado: str,
    mensaje_error: str | None = None,
    filas_procesadas: int = 0,
    filas_rechazadas: int = 0,
) -> None:
    if paso_activo is None or paso_activo.cerrado or paso_activo.id_paso < 0:
        return
    r_corrida.cerrar_paso(
        paso_activo.id_paso,
        estado=estado,
        mensaje_error=mensaje_error,
        filas_procesadas=filas_procesadas,
        filas_rechazadas=filas_rechazadas,
    )
    paso_activo.cerrado = True


def _abrir_nuevo_paso(id_corrida: str, orden: int, nombre_paso: str) -> _PasoActivo:
    return _PasoActivo(
        id_paso=r_corrida.insertar_paso(id_corrida, nombre_paso, orden=orden),
        nombre_paso=nombre_paso,
        orden=orden,
    )


def _terminar_arbol_proceso(proceso: subprocess.Popen | None, timeout_espera: float = 10.0) -> None:
    """
    Termina un subproceso y todo su árbol de procesos hijos de forma segura
    (incluyendo Windows, donde terminate() solo mata el PID inmediato).
    Siempre cosecha el proceso con wait() para evitar zombies.
    """
    if proceso is None:
        return
    if proceso.poll() is not None:
        return

    try:
        proceso.terminate()
    except OSError:
        pass

    try:
        proceso.wait(timeout=min(timeout_espera, 5.0))
        return
    except subprocess.TimeoutExpired:
        pass

    if sys.platform == "win32":
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(proceso.pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
                check=False,
            )
        except Exception:
            log.warning("[RUNNER] Fallo taskkill /T sobre PID=%s", proceso.pid, exc_info=True)

    if proceso.poll() is None:
        try:
            proceso.kill()
        except OSError:
            pass
        try:
            proceso.wait(timeout=5)
        except subprocess.TimeoutExpired:
            log.warning("[RUNNER] Subproceso PID=%s no respondió a kill()", proceso.pid)


def _bucle_heartbeat_segundo_plano(
    id_corrida: str,
    pid: int,
    intervalo_seg: int,
    detener: threading.Event,
    lock_perdido: threading.Event,
) -> None:
    """
    Único responsable de mantener vivos el heartbeat de corrida y del lock.
    Si SQL Server confirma que el lock ya no pertenece a esta corrida (fencing),
    activa lock_perdido para abortar inmediatamente el pipeline activo.
    """
    while not detener.wait(intervalo_seg):
        try:
            r_corrida.actualizar_heartbeat_corrida(id_corrida, pid)
            mantiene_lock = r_lock.actualizar_heartbeat_lock(id_corrida=id_corrida)
            if not mantiene_lock:
                log.error(
                    "[RUNNER] Pérdida de ownership del lock detectada (fencing) — señalando aborto",
                    extra={"id_corrida": id_corrida},
                )
                lock_perdido.set()
                return
        except Exception:
            log.warning("[RUNNER] heartbeat segundo plano fallo", extra={"id_corrida": id_corrida})


def _leer_stdout_en_thread(
    stdout,
    cola: "queue.Queue[str | None]",
) -> None:
    """Lee stdout línea a línea y pone cada línea en la cola. Pone None al terminar."""
    try:
        for linea in stdout:
            cola.put(linea)
    finally:
        cola.put(None)  # centinela de fin


def ejecutar_corrida(
    id_corrida: str,
    iniciado_por: str,
    comentario: str | None = None,
    timeout_segundos: int = 3600,
    heartbeat_intervalo_seg: int = 30,
    evento_parada: threading.Event | None = None,
    cancel_check_intervalo_seg: float = _INTERVALO_CHECK_CANCELACION_SEG,
) -> EstadoFinal:
    """
    Ejecuta pipeline.py para la corrida dada.

    Flujo:
        1. Registra el inicio en Auditoria.Log_Carga → obtiene id_log
        2. Actualiza Control.Corrida a EJECUTANDO
        3. Lanza subprocess con timeout de watchdog y aislamiento de grupo en Windows
        4. Lee stdout línea a línea (cola acotada) → INSERT Control.Corrida_Evento
        5. Hilo único mantiene heartbeats y aplica fencing si se pierde el lock
        6. Bucle principal verifica parada del runner, fencing, cancelación y timeouts
        7. Al terminar: actualiza Control.Corrida y Auditoria.Log_Carga

    Retorna el estado final.
    """
    pid = os.getpid()
    estado_final: EstadoFinal = "ERROR"
    codigo_retorno = -1
    id_log: int | None = None
    motivo_cierre: str | None = None
    parametros = deserializar_comentario_etl(comentario)
    modo_ejecucion = parametros["modo_ejecucion"]
    nombre_pipeline = "PIPELINE_COMPLETO" if modo_ejecucion == "completo" else "PIPELINE_FACTS"
    argumentos_pipeline = construir_argumentos_pipeline(comentario)

    # ── 1. Auditoría de inicio ─────────────────────────────────────────────────
    try:
        id_log = registrar_inicio_corrida(
            nombre_proceso="ETL_RUNNER",
            tabla_destino=nombre_pipeline,
            nombre_archivo=f"corrida_{id_corrida[:8]}_{modo_ejecucion}",
        )
    except Exception:
        log.warning("No se pudo registrar inicio en auditoría", extra={"id_corrida": id_corrida})
        r_corrida.insertar_evento(
            id_corrida,
            "[ADVERTENCIA] Fallo al registrar auditoría de inicio — la corrida continuará sin ID de log.",
            tipo="LOG",
        )

    # ── 2. Marcar corrida como EJECUTANDO ─────────────────────────────────────
    r_corrida.actualizar_estado_corrida(
        id_corrida=id_corrida,
        estado="EJECUTANDO",
        pid_runner=pid,
        id_log_auditoria=id_log,
    )
    r_corrida.insertar_evento(id_corrida, f"[RUNNER] Inicio. PID={pid}", tipo="LOG")
    pasos_activos: dict[str, _PasoActivo] = {}
    modo_estructurado = False

    # ── 3. Lanzar subprocess ──────────────────────────────────────────────────
    proceso: subprocess.Popen | None = None
    cancelado_por_heartbeat = False
    detenido_por_runner = False
    abortado_por_lock_perdido = False
    detener_heartbeat = threading.Event()
    lock_perdido = threading.Event()
    hilo_heartbeat: threading.Thread | None = None

    try:
        python_exe = _resolver_python()
        log.info(
            "[RUNNER] Lanzando subprocess",
            extra={"python": python_exe, "script": str(_SCRIPT), "pipeline_args": argumentos_pipeline},
        )
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"  # fuerza flush inmediato de stdout en el pipeline

        popen_kwargs: dict = {
            "stdout": subprocess.PIPE,
            "stderr": subprocess.STDOUT,
            "cwd": str(_DIR_ETL),
            "text": True,
            "encoding": "utf-8",
            "errors": "replace",
            "env": env,
        }
        if sys.platform == "win32":
            popen_kwargs["creationflags"] = subprocess.CREATE_NEW_PROCESS_GROUP

        proceso = subprocess.Popen(
            [python_exe, "-u", str(_SCRIPT), *argumentos_pipeline],
            **popen_kwargs,
        )
        log.info(
            "[RUNNER] Subprocess iniciado",
            extra={"id_corrida": id_corrida, "pid_pipeline": proceso.pid},
        )

        hilo_heartbeat = threading.Thread(
            target=_bucle_heartbeat_segundo_plano,
            args=(id_corrida, pid, heartbeat_intervalo_seg, detener_heartbeat, lock_perdido),
            daemon=True,
            name=f"hb-{id_corrida[:8]}",
        )
        hilo_heartbeat.start()

        cola_stdout: queue.Queue[str | None] = queue.Queue(maxsize=_MAX_COLA_STDOUT)
        hilo_stdout = threading.Thread(
            target=_leer_stdout_en_thread,
            args=(proceso.stdout, cola_stdout),
            daemon=True,
            name=f"stdout-{id_corrida[:8]}",
        )
        hilo_stdout.start()

        # ── 4. Leer stdout + watchdog/cancelación/fencing ──────────────────────
        ultimo_check_cancelacion = time.monotonic()
        deadline = time.monotonic() + timeout_segundos
        ultimo_output_paso: float | None = None
        # Métricas recolectadas pero pendientes de persistencia hasta que se aplique
        # backend/migrations/add_filas_to_corrida_paso.sql (columnas Filas_Procesadas, Filas_Rechazadas).
        _metricas_paso_actual: dict[str, int] = {"filas_procesadas": 0, "filas_rechazadas": 0}

        while True:
            ahora = time.monotonic()

            # ── Fencing: abortar si perdimos el lock ──
            if lock_perdido.is_set():
                log.error(
                    "[RUNNER] Abortando pipeline por pérdida de lock (fencing)",
                    extra={"id_corrida": id_corrida},
                )
                r_corrida.insertar_evento(
                    id_corrida,
                    "[RUNNER ERROR] Lock de ejecución perdido (fencing); abortando pipeline para evitar doble ejecución.",
                    tipo="ERROR",
                )
                _terminar_arbol_proceso(proceso)
                abortado_por_lock_perdido = True
                motivo_cierre = "Corrida abortada por pérdida de ownership del lock de ejecución."
                estado_final = "ERROR"
                break

            # ── Apagado limpio solicitado al runner ──
            if evento_parada is not None and evento_parada.is_set():
                log.warning(
                    "[RUNNER] Señal de parada del runner recibida — terminando pipeline activo",
                    extra={"id_corrida": id_corrida},
                )
                r_corrida.insertar_evento(
                    id_corrida,
                    "[RUNNER] Apagado del runner solicitado — deteniendo pipeline limpiamente.",
                    tipo="LOG",
                )
                _terminar_arbol_proceso(proceso)
                detenido_por_runner = True
                motivo_cierre = "Pipeline detenido por apagado limpio del runner."
                estado_final = "CANCELADO"
                break

            # ── Cancelación solicitada desde API ──
            if ahora - ultimo_check_cancelacion >= cancel_check_intervalo_seg:
                ultimo_check_cancelacion = ahora
                if r_corrida.corrida_fue_cancelada(id_corrida):
                    log.info("[RUNNER] Cancelación detectada, terminando proceso",
                             extra={"id_corrida": id_corrida})
                    _terminar_arbol_proceso(proceso)
                    cancelado_por_heartbeat = True
                    break

            # ── Timeout de inactividad por paso (reloj monotónico) ──
            if ultimo_output_paso is not None:
                seg_sin_output = ahora - ultimo_output_paso
                if seg_sin_output > _TIMEOUT_PASO_SEGUNDOS:
                    log.error(
                        "[EJECUTOR] Paso activo supera timeout (%ds sin output) — abortando corrida",
                        _TIMEOUT_PASO_SEGUNDOS,
                        extra={"id_corrida": id_corrida, "segundos": int(seg_sin_output)},
                    )
                    _terminar_arbol_proceso(proceso)
                    estado_final = "TIMEOUT"
                    motivo_cierre = f"Paso activo superó el límite de {_TIMEOUT_PASO_SEGUNDOS}s sin output."
                    break

            # ── Timeout global de corrida ──
            if ahora > deadline:
                log.warning("[RUNNER] Timeout alcanzado, terminando proceso",
                            extra={"id_corrida": id_corrida})
                _terminar_arbol_proceso(proceso)
                estado_final = "TIMEOUT"
                motivo_cierre = f"Corrida superó el timeout global de {timeout_segundos}s."
                break

            # ── Leer múltiples líneas de la cola (batching) ──
            lineas = []
            try:
                # Esperamos hasta 1s por la primera línea
                linea_inicial = cola_stdout.get(timeout=1.0)
                if linea_inicial is not None:
                    lineas.append(linea_inicial)
                    # Drenar el resto de la cola disponible instantáneamente (hasta 500 líneas por ciclo)
                    while len(lineas) < 500:
                        try:
                            l_extra = cola_stdout.get_nowait()
                            if l_extra is None:
                                lineas.append(None)
                                break
                            lineas.append(l_extra)
                        except queue.Empty:
                            break
                else:
                    lineas.append(None)
            except queue.Empty:
                continue  # sin output — volver a chequear cancelación/fencing/timeout

            # Procesar el batch
            eventos_batch = []
            termino_proceso = False

            for linea in lineas:
                if linea is None:
                    termino_proceso = True
                    break

                linea_limpia = _limpiar_color(linea.strip())
                if not linea_limpia:
                    continue

                if pasos_activos:
                    ultimo_output_paso = time.monotonic()

                # ── Evento estructurado @@ACP_EVENT@@ (soporta pasos paralelos) ──
                ev_est = _parsear_evento_estructurado(linea_limpia)
                if ev_est is not None:
                    modo_estructurado = True
                    ultimo_output_paso = time.monotonic()
                    clave = str(ev_est["clave"])
                    if ev_est["ev"] == "paso_inicio":
                        previo = pasos_activos.pop(clave, None)
                        if previo is not None:
                            _cerrar_paso_activo(previo, estado="OK")
                        nombre_paso = _normalizar_nombre_paso(str(ev_est.get("nombre") or clave))
                        orden_paso = int(ev_est.get("orden") or 1)
                        pasos_activos[clave] = _abrir_nuevo_paso(id_corrida, orden_paso, nombre_paso)
                    elif ev_est["ev"] == "paso_fin":
                        paso_fin = pasos_activos.pop(clave, None)
                        if paso_fin is not None:
                            estado_paso = "OK" if str(ev_est.get("estado", "OK")).upper() == "OK" else "ERROR"
                            _cerrar_paso_activo(
                                paso_fin,
                                estado=estado_paso,
                                mensaje_error=ev_est.get("error"),
                                filas_procesadas=int(ev_est.get("filas_procesadas") or 0),
                                filas_rechazadas=int(ev_est.get("filas_rechazadas") or 0),
                            )
                    continue  # no ensuciar Control.Corrida_Evento / SSE con el marcador interno

                # Agregamos a la lista de inserción en batch
                eventos_batch.append({
                    "id_corrida": id_corrida,
                    "mensaje": linea_limpia,
                    "tipo": "LOG"
                })

                # Fallback regex solo cuando el pipeline no emite @@ACP_EVENT@@
                if not modo_estructurado:
                    paso_regex = pasos_activos.get(_CLAVE_REGEX)
                    inicio_paso = _extraer_inicio_paso(linea_limpia)
                    if inicio_paso is not None:
                        orden_paso, nombre_paso = inicio_paso
                        _cerrar_paso_activo(
                            paso_regex,
                            estado="OK",
                            filas_procesadas=_metricas_paso_actual["filas_procesadas"],
                            filas_rechazadas=_metricas_paso_actual["filas_rechazadas"],
                        )
                        pasos_activos[_CLAVE_REGEX] = _abrir_nuevo_paso(id_corrida, orden_paso, nombre_paso)
                        ultimo_output_paso = time.monotonic()
                        _metricas_paso_actual = {"filas_procesadas": 0, "filas_rechazadas": 0}
                    else:
                        es_error_paso, mensaje_error = _linea_es_error_de_paso(linea_limpia, paso_regex)
                        if es_error_paso:
                            _cerrar_paso_activo(
                                paso_regex,
                                estado="ERROR",
                                mensaje_error=mensaje_error,
                                filas_procesadas=_metricas_paso_actual["filas_procesadas"],
                                filas_rechazadas=_metricas_paso_actual["filas_rechazadas"],
                            )
                        m_met = _RE_METRICAS.search(linea_limpia)
                        if m_met:
                            _metricas_paso_actual["filas_procesadas"] = int(m_met.group(1).replace(" ", ""))
                            _metricas_paso_actual["filas_rechazadas"] = int(m_met.group(2).replace(" ", ""))

            if eventos_batch:
                r_corrida.insertar_eventos_batch(eventos_batch)

            if termino_proceso:
                break

        log.info("[RUNNER] Stdout agotado, esperando fin de proceso", extra={"id_corrida": id_corrida})
        proceso.wait(timeout=10)
        codigo_retorno = proceso.returncode
        log.info(
            "[RUNNER] Proceso terminado",
            extra={"id_corrida": id_corrida, "returncode": codigo_retorno},
        )

    except subprocess.TimeoutExpired:
        _terminar_arbol_proceso(proceso)
        codigo_retorno = proceso.returncode if (proceso and proceso.returncode is not None) else -9
        estado_final = "TIMEOUT"
    except Exception as exc:
        _terminar_arbol_proceso(proceso)
        r_corrida.insertar_evento(id_corrida, f"[RUNNER ERROR] {exc}", tipo="ERROR")
        log.exception("[RUNNER] Excepción al ejecutar pipeline", extra={"id_corrida": id_corrida})
        codigo_retorno = -99
    finally:
        detener_heartbeat.set()
        if hilo_heartbeat is not None:
            hilo_heartbeat.join(timeout=max(10, heartbeat_intervalo_seg + 5))

    # ── 6. Determinar estado final ────────────────────────────────────────────
    if abortado_por_lock_perdido:
        estado_final = "ERROR"
    elif detenido_por_runner:
        estado_final = "CANCELADO"
    elif cancelado_por_heartbeat and codigo_retorno != 0:
        # Cancelación genuina: el proceso fue terminado forzosamente
        estado_final = "CANCELADO"
    elif cancelado_por_heartbeat and codigo_retorno == 0:
        # Race condition: el proceso terminó exitosamente antes de que se procesara la cancelación
        log.warning(
            "[EJECUTOR] Cancelación solicitada pero proceso terminó con código 0 — marcando OK",
            extra={"id_corrida": id_corrida},
        )
        estado_final = "OK"
    elif estado_final not in ("TIMEOUT",):
        estado_final = "OK" if codigo_retorno == 0 else "ERROR"

    if motivo_cierre:
        msg_final = motivo_cierre
    else:
        msg_final = (
            "Pipeline finalizado con éxito."
            if estado_final == "OK"
            else f"Pipeline terminó con estado {estado_final}. Código: {codigo_retorno}."
        )

    # Evento de cierre
    r_corrida.insertar_evento(id_corrida, f"[FIN] {msg_final}", tipo="FIN")

    for clave_abierta, paso_abierto in list(pasos_activos.items()):
        _cerrar_paso_activo(
            paso_abierto,
            estado="OK" if estado_final == "OK" else "ERROR",
            mensaje_error=msg_final if estado_final != "OK" else None,
            filas_procesadas=_metricas_paso_actual["filas_procesadas"] if clave_abierta == _CLAVE_REGEX else 0,
            filas_rechazadas=_metricas_paso_actual["filas_rechazadas"] if clave_abierta == _CLAVE_REGEX else 0,
        )
    pasos_activos.clear()

    # Actualizar Control.Corrida
    r_corrida.actualizar_estado_corrida(
        id_corrida=id_corrida,
        estado=estado_final,
        mensaje_final=msg_final,
    )

    # Actualizar Auditoria.Log_Carga
    if id_log is not None:
        try:
            registrar_fin_corrida(
                id_log=id_log,
                estado="OK" if estado_final == "OK" else "ERROR",
                mensaje_error=msg_final if estado_final != "OK" else None,
            )
        except Exception:
            log.warning("No se pudo actualizar auditoría al finalizar")
            r_corrida.insertar_evento(
                id_corrida,
                "[ADVERTENCIA] Fallo al actualizar registro de auditoría al finalizar.",
                tipo="LOG",
            )

    log.info(
        "[RUNNER] Corrida finalizada",
        extra={"id_corrida": id_corrida, "estado": estado_final, "codigo": codigo_retorno},
    )

    if estado_final == "OK":
        EventBus.task_finished.send(
            "ejecutor",
            id_corrida=id_corrida,
            estado=estado_final,
            iniciado_por=iniciado_por,
        )
    else:
        EventBus.task_failed.send(
            "ejecutor",
            id_corrida=id_corrida,
            estado=estado_final,
            error=msg_final,
        )

    return estado_final
