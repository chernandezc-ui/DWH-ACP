"""
repositorios/repo_comandos.py
=============================
Cola de comandos asíncronos para el runner ETL (Control.Comando_Ejecucion).
"""

from __future__ import annotations
from typing import Literal

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from nucleo.conexion import obtener_engine
from nucleo.excepciones import ErrorBaseDatos
from nucleo.logging import obtener_logger

log = obtener_logger(__name__)

TipoComando    = Literal["INICIAR", "CANCELAR", "REINTENTAR"]
EstadoComando  = Literal["PENDIENTE", "PROCESANDO", "PROCESADO", "ERROR_COLA"]

def encolar_comando(
    id_corrida: str,
    iniciado_por: str,
    tipo_comando: TipoComando = "INICIAR",
    comentario: str | None = None,
    max_reintentos: int = 0,
    timeout_seg: int = 3600,
) -> int:
    try:
        with obtener_engine().begin() as con:
            resultado = con.execute(
                text("""
                    INSERT INTO Control.Comando_Ejecucion
                        (ID_Corrida, Tipo_Comando, Iniciado_Por, Comentario,
                         Max_Reintentos, Timeout_Seg, Estado_Cmd, Fecha_Comando)
                    OUTPUT INSERTED.ID_Comando
                    VALUES
                        (:corrida, :tipo, :usuario, :comentario,
                         :max_ret, :timeout, 'PENDIENTE', SYSUTCDATETIME())
                """),
                {
                    "corrida":    id_corrida,
                    "tipo":       tipo_comando,
                    "usuario":    iniciado_por,
                    "comentario": comentario,
                    "max_ret":    max_reintentos,
                    "timeout":    timeout_seg,
                },
            )
            return resultado.fetchone()[0]
    except SQLAlchemyError:
        log.exception("Error al encolar comando")
        raise ErrorBaseDatos()

def tomar_comando_pendiente() -> dict | None:
    try:
        with obtener_engine().begin() as con:
            fila = con.execute(
                text("""
                    -- Patrón "queue table" de SQL Server:
                    -- UPDLOCK   → adquiere lock de escritura en la fila seleccionada (evita doble-pick)
                    -- READPAST  → salta filas ya locked (otros runners toman comandos distintos)
                    -- ROWLOCK   → scope mínimo (no table/page lock)
                    --
                    -- Índice recomendado para evitar contención en alta concurrencia:
                    -- CREATE INDEX IX_Comando_Estado_Fecha
                    --     ON Control.Comando_Ejecucion (Estado_Cmd, Fecha_Comando ASC)
                    --     WHERE Estado_Cmd = 'PENDIENTE';
                    ;WITH siguiente AS (
                        SELECT TOP (1)
                            ID_Comando
                        FROM Control.Comando_Ejecucion WITH (UPDLOCK, READPAST, ROWLOCK)
                        WHERE Estado_Cmd = 'PENDIENTE'
                          AND Tipo_Comando IN ('INICIAR', 'REINTENTAR')
                        ORDER BY Fecha_Comando ASC, ID_Comando ASC
                    )
                    UPDATE ce
                    SET Estado_Cmd = 'PROCESANDO', Fecha_Proceso = SYSUTCDATETIME()
                    OUTPUT
                        INSERTED.ID_Comando,
                        INSERTED.ID_Corrida,
                        INSERTED.Tipo_Comando,
                        INSERTED.Iniciado_Por,
                        INSERTED.Comentario,
                        INSERTED.Max_Reintentos,
                        INSERTED.Timeout_Seg
                    FROM Control.Comando_Ejecucion ce
                    INNER JOIN siguiente
                        ON siguiente.ID_Comando = ce.ID_Comando
                """)
            ).fetchone()
            return dict(fila._mapping) if fila else None
    except SQLAlchemyError:
        log.exception("Error al tomar comando pendiente")
        return None

def marcar_comando(id_comando: int, estado: EstadoComando, mensaje: str | None = None) -> None:
    try:
        with obtener_engine().begin() as con:
            con.execute(
                text("""
                    UPDATE Control.Comando_Ejecucion
                    SET Estado_Cmd = :estado, Mensaje_Error = :msg
                    WHERE ID_Comando = :id
                """),
                {"estado": estado, "msg": mensaje, "id": id_comando},
            )
    except SQLAlchemyError:
        log.warning("No se pudo marcar comando", extra={"id_comando": id_comando})

def reencolar_comando(id_comando: int, mensaje: str | None = None) -> None:
    """
    Devuelve un comando tomado (PROCESANDO) a estado PENDIENTE cuando el lock
    está ocupado por otra corrida, preservando semántica FIFO de cola.
    """
    try:
        with obtener_engine().begin() as con:
            con.execute(
                text("""
                    UPDATE Control.Comando_Ejecucion
                    SET Estado_Cmd = 'PENDIENTE',
                        Fecha_Proceso = NULL,
                        Mensaje_Error = :msg
                    WHERE ID_Comando = :id AND Estado_Cmd = 'PROCESANDO'
                """),
                {"id": id_comando, "msg": mensaje},
            )
    except SQLAlchemyError:
        log.warning("No se pudo reencolar comando", extra={"id_comando": id_comando})

def recuperar_comandos_huerfanos(timeout_seg: int = 120) -> int:
    """
    Reconcilia comandos atascados en PROCESANDO tras una caída del runner:
      - Si su corrida ya terminó (OK/CANCELADO) → PROCESADO
      - Si su corrida falló/expiró (ERROR/TIMEOUT) → ERROR_COLA
      - Si su corrida sigue PENDIENTE (caída entre pick y arranque) → PENDIENTE
    Retorna la cantidad total de comandos reconciliados.
    """
    reconciliados = 0
    try:
        with obtener_engine().begin() as con:
            r_terminados = con.execute(
                text("""
                    UPDATE ce
                    SET ce.Estado_Cmd = CASE
                            WHEN c.Estado IN ('OK', 'CANCELADO') THEN 'PROCESADO'
                            ELSE 'ERROR_COLA'
                        END,
                        ce.Mensaje_Error = COALESCE(
                            ce.Mensaje_Error,
                            'Comando huérfano reconciliado al reiniciar el runner.'
                        )
                    FROM Control.Comando_Ejecucion ce
                    INNER JOIN Control.Corrida c
                        ON c.ID_Corrida = ce.ID_Corrida
                    WHERE ce.Estado_Cmd = 'PROCESANDO'
                      AND c.Estado IN ('OK', 'ERROR', 'CANCELADO', 'TIMEOUT')
                """)
            ).rowcount
            reconciliados += max(0, r_terminados or 0)

            r_reencolados = con.execute(
                text("""
                    UPDATE ce
                    SET ce.Estado_Cmd = 'PENDIENTE',
                        ce.Fecha_Proceso = NULL,
                        ce.Mensaje_Error = 'Reencolado automáticamente tras reinicio del runner.'
                    FROM Control.Comando_Ejecucion ce
                    INNER JOIN Control.Corrida c
                        ON c.ID_Corrida = ce.ID_Corrida
                    WHERE ce.Estado_Cmd = 'PROCESANDO'
                      AND c.Estado = 'PENDIENTE'
                      AND (
                          ce.Fecha_Proceso IS NULL
                          OR DATEDIFF(SECOND, ce.Fecha_Proceso, SYSUTCDATETIME()) > :timeout_seg
                      )
                """),
                {"timeout_seg": timeout_seg},
            ).rowcount
            reconciliados += max(0, r_reencolados or 0)
    except SQLAlchemyError:
        log.warning("[COLA] Error al recuperar comandos huérfanos", exc_info=True)
    return reconciliados
