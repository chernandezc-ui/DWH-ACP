"""
repositorios/repo_locks.py
==========================
Gestión de exclusión mutua para el runner ETL (Control.Bloqueo_Ejecucion).
"""

from __future__ import annotations
from datetime import datetime
import os
import socket

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from nucleo.conexion import obtener_engine
from nucleo.excepciones import ErrorBaseDatos, ErrorRecursoNoEncontrado
from nucleo.logging import obtener_logger

log = obtener_logger(__name__)
_HOSTNAME = socket.gethostname()
_RUNNER_ID_DEFAULT = "DEFAULT"

def adquirir_lock(id_corrida: str, timeout_lock_seg: int = 120) -> bool:
    try:
        with obtener_engine().begin() as con:
            rows = con.execute(
                text("""
                    UPDATE Control.Bloqueo_Ejecucion
                    SET
                        ID_Corrida_Activa = :corrida,
                        Adquirido_Por     = :host,
                        Fecha_Adquisicion = SYSUTCDATETIME(),
                        Heartbeat         = SYSUTCDATETIME()
                    WHERE ID_Lock = 1
                      AND (
                          ID_Corrida_Activa IS NULL
                          OR Heartbeat IS NULL
                          OR DATEDIFF(SECOND, Heartbeat, SYSUTCDATETIME()) > :timeout_lock
                      )
                """),
                {
                    "corrida":      id_corrida,
                    "host":         _HOSTNAME,
                    "timeout_lock": timeout_lock_seg,
                },
            ).rowcount
            return rows == 1
    except SQLAlchemyError:
        log.exception("Error al adquirir lock")
        return False

def liberar_lock(id_corrida: str) -> None:
    try:
        with obtener_engine().begin() as con:
            con.execute(
                text("""
                    UPDATE Control.Bloqueo_Ejecucion
                    SET ID_Corrida_Activa = NULL, Adquirido_Por = NULL,
                        Fecha_Adquisicion = NULL, Heartbeat = NULL
                    WHERE ID_Lock = 1 AND ID_Corrida_Activa = :corrida
                """),
                {"corrida": id_corrida},
            )
    except SQLAlchemyError:
        log.warning("No se pudo liberar el lock", extra={"id_corrida": id_corrida})

def limpiar_lock_vencido(timeout_lock_seg: int = 120) -> str | None:
    """
    Libera automáticamente un lock vencido al arrancar el runner.
    Retorna el ID_Corrida_Activa liberado, o None si el lock estaba libre o vigente.
    """
    try:
        with obtener_engine().begin() as con:
            fila = con.execute(
                text("""
                    UPDATE Control.Bloqueo_Ejecucion
                    SET ID_Corrida_Activa = NULL,
                        Adquirido_Por     = NULL,
                        Fecha_Adquisicion = NULL,
                        Heartbeat         = NULL
                    OUTPUT DELETED.ID_Corrida_Activa
                    WHERE ID_Lock = 1
                      AND ID_Corrida_Activa IS NOT NULL
                      AND (
                          Heartbeat IS NULL
                          OR DATEDIFF(SECOND, Heartbeat, SYSUTCDATETIME()) > :timeout_lock
                      )
                """),
                {"timeout_lock": timeout_lock_seg},
            ).fetchone()
            return fila[0] if fila else None
    except SQLAlchemyError:
        log.warning("[LOCK] Error al limpiar lock vencido al arranque", exc_info=True)
        return None

def actualizar_heartbeat_lock(id_corrida: str | None = None) -> bool:
    """
    Refresca el heartbeat del lock activo usando reloj UTC de SQL Server.
    Si se pasa id_corrida, solo actualiza si el lock pertenece a esa corrida
    (fencing: evita refrescar un lock robado por otro runner).

    Retorna:
        False si la BD confirmó que el lock ya NO pertenece a id_corrida (rows == 0).
        True en caso contrario (actualizado o error transitorio de red/BD).
    """
    try:
        with obtener_engine().begin() as con:
            if id_corrida is not None:
                rows = con.execute(
                    text(
                        "UPDATE Control.Bloqueo_Ejecucion "
                        "SET Heartbeat = SYSUTCDATETIME() "
                        "WHERE ID_Lock = 1 AND ID_Corrida_Activa = :corrida"
                    ),
                    {"corrida": id_corrida},
                ).rowcount
                if rows == 0:
                    log.warning(
                        "[LOCK] Heartbeat no aplicado — lock ya no pertenece a esta corrida",
                        extra={"id_corrida": id_corrida},
                    )
                    return False
                return True
            con.execute(
                text("UPDATE Control.Bloqueo_Ejecucion SET Heartbeat = SYSUTCDATETIME() WHERE ID_Lock = 1")
            )
            return True
    except SQLAlchemyError:
        log.warning("[LOCK] Fallo al actualizar heartbeat del lock", exc_info=True)
        return True

def lock_activo() -> dict | None:
    try:
        with obtener_engine().connect() as con:
            fila = con.execute(
                text("""
                    SELECT ID_Corrida_Activa, Adquirido_Por,
                           Fecha_Adquisicion, Heartbeat
                    FROM Control.Bloqueo_Ejecucion
                    WHERE ID_Lock = 1 AND ID_Corrida_Activa IS NOT NULL
                """)
            ).fetchone()
            return dict(fila._mapping) if fila else None
    except SQLAlchemyError:
        return None

def obtener_estado_lock(timeout_lock_seg: int = 120) -> dict:
    try:
        with obtener_engine().connect() as con:
            fila = con.execute(
                text("""
                    SELECT
                        ID_Lock                 AS id_lock,
                        ID_Corrida_Activa       AS id_corrida_activa,
                        Adquirido_Por           AS adquirido_por,
                        Fecha_Adquisicion       AS fecha_adquisicion,
                        Heartbeat               AS heartbeat,
                        CASE
                            WHEN ID_Corrida_Activa IS NULL THEN 'LIBRE'
                            WHEN Heartbeat IS NULL THEN 'VENCIDO'
                            WHEN DATEDIFF(SECOND, Heartbeat, SYSUTCDATETIME()) > :timeout_lock THEN 'VENCIDO'
                            ELSE 'ACTIVO'
                        END AS estado_lock,
                        CASE
                            WHEN Heartbeat IS NULL THEN NULL
                            ELSE DATEDIFF(SECOND, Heartbeat, SYSUTCDATETIME())
                        END AS segundos_desde_heartbeat
                    FROM Control.Bloqueo_Ejecucion
                    WHERE ID_Lock = 1
                """),
                {"timeout_lock": timeout_lock_seg},
            ).fetchone()
            if not fila:
                raise ErrorRecursoNoEncontrado()
            data = dict(fila._mapping)
            for campo in ("fecha_adquisicion", "heartbeat"):
                if isinstance(data.get(campo), datetime):
                    data[campo] = data[campo].isoformat()
            return data
    except SQLAlchemyError:
        log.exception("Error al consultar estado del lock")
        raise ErrorBaseDatos()


# ── Heartbeat de liveness del proceso worker (Control.Runner_Heartbeat) ───────

def actualizar_heartbeat_worker(
    estado_worker: str = "IDLE",
    id_corrida_activa: str | None = None,
    pid: int | None = None,
    runner_id: str = _RUNNER_ID_DEFAULT,
) -> bool:
    """
    Registra o actualiza el latido del proceso runner en Control.Runner_Heartbeat.
    Usa reloj único SYSUTCDATETIME(). Degrada silenciosamente si la tabla aún no
    existe (despliegue zero-downtime antes de aplicar fase72).
    """
    pid_actual = pid if pid is not None else os.getpid()
    try:
        with obtener_engine().begin() as con:
            rows = con.execute(
                text("""
                    UPDATE Control.Runner_Heartbeat
                    SET Hostname             = :host,
                        PID                  = :pid,
                        Estado_Worker        = :estado,
                        ID_Corrida_Activa    = :corrida,
                        Ultimo_Heartbeat_UTC = SYSUTCDATETIME()
                    WHERE Runner_ID = :runner_id
                """),
                {
                    "host":      _HOSTNAME,
                    "pid":       pid_actual,
                    "estado":    estado_worker,
                    "corrida":   id_corrida_activa,
                    "runner_id": runner_id,
                },
            ).rowcount
            if rows == 0:
                con.execute(
                    text("""
                        INSERT INTO Control.Runner_Heartbeat
                            (Runner_ID, Hostname, PID, Estado_Worker,
                             ID_Corrida_Activa, Fecha_Inicio_UTC, Ultimo_Heartbeat_UTC)
                        VALUES
                            (:runner_id, :host, :pid, :estado,
                             :corrida, SYSUTCDATETIME(), SYSUTCDATETIME())
                    """),
                    {
                        "runner_id": runner_id,
                        "host":      _HOSTNAME,
                        "pid":       pid_actual,
                        "estado":    estado_worker,
                        "corrida":   id_corrida_activa,
                    },
                )
            return True
    except SQLAlchemyError as exc:
        if "Invalid object name" in str(exc) or "208" in str(exc):
            return False
        log.warning("[RUNNER_HB] No se pudo actualizar heartbeat del worker", exc_info=True)
        return False


def marcar_worker_detenido(runner_id: str = _RUNNER_ID_DEFAULT) -> None:
    """Marca el worker como DETENIDO durante el apagado limpio del runner."""
    try:
        with obtener_engine().begin() as con:
            con.execute(
                text("""
                    UPDATE Control.Runner_Heartbeat
                    SET Estado_Worker        = 'DETENIDO',
                        ID_Corrida_Activa    = NULL,
                        Ultimo_Heartbeat_UTC = SYSUTCDATETIME()
                    WHERE Runner_ID = :runner_id
                """),
                {"runner_id": runner_id},
            )
    except SQLAlchemyError:
        pass


def obtener_estado_worker(
    ttl_seg: int = 45,
    runner_id: str = _RUNNER_ID_DEFAULT,
) -> dict | None:
    """
    Consulta el estado de liveness del worker en Control.Runner_Heartbeat.
    Retorna None si la tabla aún no existe o nunca se ha registrado un worker
    (evita falsos 503 en entornos sin migrar o con runner deshabilitado).
    """
    try:
        with obtener_engine().connect() as con:
            fila = con.execute(
                text("""
                    SELECT
                        Runner_ID            AS runner_id,
                        Hostname             AS hostname,
                        PID                  AS pid,
                        Estado_Worker        AS estado_worker,
                        ID_Corrida_Activa    AS id_corrida_activa,
                        Fecha_Inicio_UTC     AS fecha_inicio_utc,
                        Ultimo_Heartbeat_UTC AS ultimo_heartbeat_utc,
                        DATEDIFF(SECOND, Ultimo_Heartbeat_UTC, SYSUTCDATETIME()) AS segundos_desde_heartbeat,
                        CASE
                            WHEN Estado_Worker = 'DETENIDO' THEN 0
                            WHEN DATEDIFF(SECOND, Ultimo_Heartbeat_UTC, SYSUTCDATETIME()) > :ttl_seg THEN 0
                            ELSE 1
                        END AS vivo
                    FROM Control.Runner_Heartbeat
                    WHERE Runner_ID = :runner_id
                """),
                {"ttl_seg": ttl_seg, "runner_id": runner_id},
            ).fetchone()
            if not fila:
                return None
            data = dict(fila._mapping)
            data["vivo"] = bool(data.get("vivo"))
            for campo in ("fecha_inicio_utc", "ultimo_heartbeat_utc"):
                if isinstance(data.get(campo), datetime):
                    data[campo] = data[campo].isoformat()
            return data
    except SQLAlchemyError as exc:
        if "Invalid object name" in str(exc) or "208" in str(exc):
            return None
        log.warning("[RUNNER_HB] Error al consultar estado del worker", exc_info=True)
        return None
