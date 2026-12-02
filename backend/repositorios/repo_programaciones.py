"""
repositorios/repo_programaciones.py
===================================
Repositorio y motor transaccional de Task Scheduler ETL (Control.Programacion_ETL).

Reglas:
  - Todos los timestamps operativos en SQL usan SYSUTCDATETIME() (UTC).
  - La intención del usuario (Hora_Ejecucion / Dias_Semana) se interpreta en
    Zona_Horaria (default America/Lima, con fallback UTC-5 si falta tzdata en Windows)
    y se convierte a UTC al calcular Proxima_Ejecucion_UTC.
  - Claim atómico con WITH (UPDLOCK, READPAST, ROWLOCK) en una sola transacción:
    INSERT Control.Corrida + INSERT Control.Comando_Ejecucion + UPDATE Control.Programacion_ETL.
  - Política anti-misfire: si el servidor estuvo apagado más allá de VENTANA_MISFIRE_SEG
    (15 min), re-ancla Proxima_Ejecucion_UTC estrictamente en el futuro sin disparar ráfagas.
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timedelta, timezone, tzinfo
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from nucleo.conexion import obtener_engine
from nucleo.etl_argumentos import serializar_comentario_etl
from nucleo.excepciones import ErrorBaseDatos, ErrorRecursoNoEncontrado
from nucleo.logging import obtener_logger

log = obtener_logger(__name__)

VENTANA_MISFIRE_SEG_DEFAULT = 900  # 15 minutos de gracia
_ZONA_DEFAULT = "America/Lima"

_DIAS_MAP: dict[str, int] = {
    "LUN": 0,
    "MAR": 1,
    "MIE": 2,
    "JUE": 3,
    "VIE": 4,
    "SAB": 5,
    "DOM": 6,
}


def _obtener_tz(zona_horaria: str | None = _ZONA_DEFAULT) -> tzinfo:
    nombre = (zona_horaria or _ZONA_DEFAULT).strip() or _ZONA_DEFAULT
    try:
        return ZoneInfo(nombre)
    except ZoneInfoNotFoundError:
        if nombre == "America/Lima":
            return timezone(timedelta(hours=-5))
        return timezone.utc


def normalizar_dias_semana(dias: list[str] | str | None) -> list[str]:
    if not dias:
        return []
    tokens = dias.split(",") if isinstance(dias, str) else list(dias)
    vistos: list[str] = []
    for t in tokens:
        norm = str(t).strip().upper()[:3]
        if norm in _DIAS_MAP and norm not in vistos:
            vistos.append(norm)
    return vistos


def calcular_proxima_ejecucion_utc(
    tipo_frecuencia: str,
    *,
    hora_ejecucion: str | None = None,
    dias_semana: list[str] | str | None = None,
    intervalo_horas: int | None = None,
    zona_horaria: str = _ZONA_DEFAULT,
    referencia_utc: datetime | None = None,
) -> datetime:
    """
    Calcula la próxima ejecución en UTC (naive, precisión de segundos)
    estrictamente posterior a `referencia_utc`.
    """
    ref_utc = referencia_utc or datetime.now(tz=timezone.utc)
    if ref_utc.tzinfo is None:
        ref_utc = ref_utc.replace(tzinfo=timezone.utc)
    else:
        ref_utc = ref_utc.astimezone(timezone.utc)

    tipo = (tipo_frecuencia or "DIARIO").strip().upper()

    if tipo == "INTERVALO_HORAS":
        horas = max(1, int(intervalo_horas or 1))
        siguiente = (ref_utc + timedelta(hours=horas)).replace(microsecond=0)
        return siguiente.replace(tzinfo=None)

    # DIARIO o SEMANAL → interpretar Hora_Ejecucion en zona local
    tz = _obtener_tz(zona_horaria)
    ref_local = ref_utc.astimezone(tz)
    hora_str = (hora_ejecucion or "06:00").strip()
    try:
        hh_s, mm_s = hora_str.split(":", 1)
        hh, mm = int(hh_s), int(mm_s)
    except (ValueError, AttributeError):
        hh, mm = 6, 0
    hh = max(0, min(23, hh))
    mm = max(0, min(59, mm))

    if tipo == "DIARIO":
        candidato = ref_local.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if candidato <= ref_local:
            candidato = candidato + timedelta(days=1)
        return candidato.astimezone(timezone.utc).replace(tzinfo=None, microsecond=0)

    if tipo == "SEMANAL":
        dias_norm = normalizar_dias_semana(dias_semana)
        dias_idx = {_DIAS_MAP[d] for d in dias_norm} or {0}  # default Lunes
        for offset in range(0, 8):
            dia_base = ref_local + timedelta(days=offset)
            if dia_base.weekday() not in dias_idx:
                continue
            candidato = dia_base.replace(hour=hh, minute=mm, second=0, microsecond=0)
            if candidato > ref_local:
                return candidato.astimezone(timezone.utc).replace(tzinfo=None, microsecond=0)

    # Fallback seguro: +24h
    return (ref_utc + timedelta(hours=24)).replace(tzinfo=None, microsecond=0)


def _fila_a_dict(fila) -> dict:
    m = dict(fila._mapping)
    raw_facts = m.pop("facts_json", None)
    facts: list[str] = []
    if raw_facts:
        try:
            parsed = json.loads(raw_facts)
            if isinstance(parsed, list):
                facts = [str(f) for f in parsed]
        except (ValueError, TypeError):
            facts = []
    m["facts"] = facts
    m["dias_semana"] = normalizar_dias_semana(m.get("dias_semana"))
    m["activo"] = bool(m.get("activo"))
    m["incluir_dependencias"] = bool(m.get("incluir_dependencias", True))
    m["refrescar_gold"] = bool(m.get("refrescar_gold", True))
    m["forzar_relectura"] = bool(m.get("forzar_relectura", False))
    m["evitar_solapamiento"] = bool(m.get("evitar_solapamiento", True))
    return m


_SELECT_BASE = """
    SELECT
        ID_Programacion       AS id_programacion,
        Nombre                AS nombre,
        Descripcion           AS descripcion,
        Activo                AS activo,
        Tipo_Frecuencia       AS tipo_frecuencia,
        Zona_Horaria          AS zona_horaria,
        Hora_Ejecucion        AS hora_ejecucion,
        Dias_Semana           AS dias_semana,
        Intervalo_Horas       AS intervalo_horas,
        Modo_Ejecucion        AS modo_ejecucion,
        Facts_JSON            AS facts_json,
        Incluir_Dependencias  AS incluir_dependencias,
        Refrescar_Gold        AS refrescar_gold,
        Forzar_Relectura      AS forzar_relectura,
        Max_Reintentos        AS max_reintentos,
        Timeout_Seg           AS timeout_seg,
        Evitar_Solapamiento   AS evitar_solapamiento,
        Ultima_Ejecucion_UTC  AS ultima_ejecucion_utc,
        Proxima_Ejecucion_UTC AS proxima_ejecucion_utc,
        Ultima_Corrida_ID     AS ultima_corrida_id,
        Ultimo_Estado         AS ultimo_estado,
        Creado_Por            AS creado_por,
        Actualizado_Por       AS actualizado_por,
        Creado_En_UTC         AS creado_en_utc,
        Actualizado_En_UTC    AS actualizado_en_utc
    FROM Control.Programacion_ETL
"""


def listar_programaciones() -> list[dict]:
    try:
        with obtener_engine().connect() as con:
            filas = con.execute(
                text(f"{_SELECT_BASE} ORDER BY Activo DESC, ID_Programacion ASC")
            ).fetchall()
            return [_fila_a_dict(f) for f in filas]
    except SQLAlchemyError as exc:
        if "Invalid object name" in str(exc) or "208" in str(exc):
            return []
        log.exception("Error al listar programaciones ETL")
        raise ErrorBaseDatos()


def obtener_programacion(id_programacion: int) -> dict | None:
    try:
        with obtener_engine().connect() as con:
            fila = con.execute(
                text(f"{_SELECT_BASE} WHERE ID_Programacion = :id"),
                {"id": id_programacion},
            ).fetchone()
            return _fila_a_dict(fila) if fila else None
    except SQLAlchemyError as exc:
        if "Invalid object name" in str(exc) or "208" in str(exc):
            return None
        log.exception("Error al obtener programación ETL", extra={"id_programacion": id_programacion})
        raise ErrorBaseDatos()


def crear_programacion(
    *,
    nombre: str,
    descripcion: str | None,
    activo: bool,
    tipo_frecuencia: str,
    zona_horaria: str,
    hora_ejecucion: str | None,
    dias_semana: list[str] | None,
    intervalo_horas: int | None,
    modo_ejecucion: str,
    facts: list[str] | None,
    incluir_dependencias: bool,
    refrescar_gold: bool,
    forzar_relectura: bool,
    max_reintentos: int,
    timeout_seg: int,
    evitar_solapamiento: bool,
    usuario: str,
) -> dict:
    dias_str = ",".join(normalizar_dias_semana(dias_semana)) or None
    facts_json = json.dumps(facts, ensure_ascii=False) if facts else None
    proxima = (
        calcular_proxima_ejecucion_utc(
            tipo_frecuencia,
            hora_ejecucion=hora_ejecucion,
            dias_semana=dias_str,
            intervalo_horas=intervalo_horas,
            zona_horaria=zona_horaria,
        )
        if activo
        else None
    )
    try:
        with obtener_engine().begin() as con:
            res = con.execute(
                text("""
                    INSERT INTO Control.Programacion_ETL (
                        Nombre, Descripcion, Activo, Tipo_Frecuencia, Zona_Horaria,
                        Hora_Ejecucion, Dias_Semana, Intervalo_Horas,
                        Modo_Ejecucion, Facts_JSON, Incluir_Dependencias,
                        Refrescar_Gold, Forzar_Relectura, Max_Reintentos,
                        Timeout_Seg, Evitar_Solapamiento, Proxima_Ejecucion_UTC,
                        Creado_Por, Actualizado_Por, Creado_En_UTC, Actualizado_En_UTC
                    )
                    OUTPUT INSERTED.ID_Programacion
                    VALUES (
                        :nombre, :desc, :activo, :tipo, :zona,
                        :hora, :dias, :intervalo,
                        :modo, :facts_json, :inc_dep,
                        :ref_gold, :forzar, :max_ret,
                        :timeout, :no_overlap, :proxima,
                        :usuario, :usuario, SYSUTCDATETIME(), SYSUTCDATETIME()
                    )
                """),
                {
                    "nombre": nombre[:120],
                    "desc": descripcion[:300] if descripcion else None,
                    "activo": 1 if activo else 0,
                    "tipo": tipo_frecuencia,
                    "zona": zona_horaria or _ZONA_DEFAULT,
                    "hora": hora_ejecucion,
                    "dias": dias_str,
                    "intervalo": intervalo_horas,
                    "modo": modo_ejecucion,
                    "facts_json": facts_json,
                    "inc_dep": 1 if incluir_dependencias else 0,
                    "ref_gold": 1 if refrescar_gold else 0,
                    "forzar": 1 if forzar_relectura else 0,
                    "max_ret": max(0, int(max_reintentos)),
                    "timeout": max(60, int(timeout_seg)),
                    "no_overlap": 1 if evitar_solapamiento else 0,
                    "proxima": proxima,
                    "usuario": usuario[:100],
                },
            )
            nuevo_id = int(res.fetchone()[0])
    except SQLAlchemyError:
        log.exception("Error al crear programación ETL")
        raise ErrorBaseDatos()

    creada = obtener_programacion(nuevo_id)
    if creada is None:
        raise ErrorBaseDatos()
    return creada


def actualizar_programacion(
    id_programacion: int,
    cambios: dict,
    usuario: str,
) -> dict:
    actual = obtener_programacion(id_programacion)
    if actual is None:
        raise ErrorRecursoNoEncontrado()

    combinado = {**actual, **{k: v for k, v in cambios.items() if v is not None}}
    if "descripcion" in cambios:
        combinado["descripcion"] = cambios["descripcion"]
    if "facts" in cambios:
        combinado["facts"] = cambios["facts"] or []
    if "dias_semana" in cambios:
        combinado["dias_semana"] = normalizar_dias_semana(cambios["dias_semana"])

    dias_str = ",".join(normalizar_dias_semana(combinado.get("dias_semana"))) or None
    facts_list = combinado.get("facts") or []
    facts_json = json.dumps(facts_list, ensure_ascii=False) if facts_list else None
    activo = bool(combinado.get("activo"))

    proxima = (
        calcular_proxima_ejecucion_utc(
            combinado["tipo_frecuencia"],
            hora_ejecucion=combinado.get("hora_ejecucion"),
            dias_semana=dias_str,
            intervalo_horas=combinado.get("intervalo_horas"),
            zona_horaria=combinado.get("zona_horaria") or _ZONA_DEFAULT,
        )
        if activo
        else None
    )

    try:
        with obtener_engine().begin() as con:
            con.execute(
                text("""
                    UPDATE Control.Programacion_ETL
                    SET Nombre                = :nombre,
                        Descripcion           = :desc,
                        Activo                = :activo,
                        Tipo_Frecuencia       = :tipo,
                        Zona_Horaria          = :zona,
                        Hora_Ejecucion        = :hora,
                        Dias_Semana           = :dias,
                        Intervalo_Horas       = :intervalo,
                        Modo_Ejecucion        = :modo,
                        Facts_JSON            = :facts_json,
                        Incluir_Dependencias  = :inc_dep,
                        Refrescar_Gold        = :ref_gold,
                        Forzar_Relectura      = :forzar,
                        Max_Reintentos        = :max_ret,
                        Timeout_Seg           = :timeout,
                        Evitar_Solapamiento   = :no_overlap,
                        Proxima_Ejecucion_UTC = :proxima,
                        Actualizado_Por       = :usuario,
                        Actualizado_En_UTC    = SYSUTCDATETIME()
                    WHERE ID_Programacion = :id
                """),
                {
                    "id": id_programacion,
                    "nombre": str(combinado["nombre"])[:120],
                    "desc": str(combinado["descripcion"])[:300] if combinado.get("descripcion") else None,
                    "activo": 1 if activo else 0,
                    "tipo": combinado["tipo_frecuencia"],
                    "zona": combinado.get("zona_horaria") or _ZONA_DEFAULT,
                    "hora": combinado.get("hora_ejecucion"),
                    "dias": dias_str,
                    "intervalo": combinado.get("intervalo_horas"),
                    "modo": combinado["modo_ejecucion"],
                    "facts_json": facts_json,
                    "inc_dep": 1 if combinado.get("incluir_dependencias", True) else 0,
                    "ref_gold": 1 if combinado.get("refrescar_gold", True) else 0,
                    "forzar": 1 if combinado.get("forzar_relectura", False) else 0,
                    "max_ret": max(0, int(combinado.get("max_reintentos", 1))),
                    "timeout": max(60, int(combinado.get("timeout_seg", 3600))),
                    "no_overlap": 1 if combinado.get("evitar_solapamiento", True) else 0,
                    "proxima": proxima,
                    "usuario": usuario[:100],
                },
            )
    except SQLAlchemyError:
        log.exception("Error al actualizar programación ETL", extra={"id_programacion": id_programacion})
        raise ErrorBaseDatos()

    actualizada = obtener_programacion(id_programacion)
    if actualizada is None:
        raise ErrorRecursoNoEncontrado()
    return actualizada


def eliminar_programacion(id_programacion: int) -> bool:
    try:
        with obtener_engine().begin() as con:
            rows = con.execute(
                text("DELETE FROM Control.Programacion_ETL WHERE ID_Programacion = :id"),
                {"id": id_programacion},
            ).rowcount
            return rows > 0
    except SQLAlchemyError:
        log.exception("Error al eliminar programación ETL", extra={"id_programacion": id_programacion})
        raise ErrorBaseDatos()


def _construir_comentario_programacion(prog: dict) -> str:
    """Serializa las opciones ETL acotando el texto humano para respetar VARCHAR(500)."""
    etiqueta = f"[PROG#{prog['id_programacion']}] {str(prog['nombre'])[:60]}"
    return serializar_comentario_etl(
        comentario_usuario=etiqueta,
        modo_ejecucion=prog.get("modo_ejecucion", "completo"),
        facts=prog.get("facts") or None,
        incluir_dependencias=bool(prog.get("incluir_dependencias", True)),
        refrescar_gold=bool(prog.get("refrescar_gold", True)),
        forzar_relectura_bronce=bool(prog.get("forzar_relectura", False)),
    )


def _encolar_corrida_en_transaccion(
    con,
    prog: dict,
    *,
    iniciado_por: str,
) -> str:
    id_corrida = str(uuid.uuid4())
    comentario = _construir_comentario_programacion(prog)
    max_ret = max(0, int(prog.get("max_reintentos") or 0))
    timeout_seg = max(60, int(prog.get("timeout_seg") or 3600))

    con.execute(
        text("""
            INSERT INTO Control.Corrida
                (ID_Corrida, Iniciado_Por, Comentario, Estado,
                 Intento_Numero, Max_Reintentos, Timeout_Segundos, Fecha_Solicitud)
            VALUES
                (:id, :usuario, :comentario, 'PENDIENTE',
                 1, :max_ret, :timeout, SYSUTCDATETIME())
        """),
        {
            "id": id_corrida,
            "usuario": iniciado_por[:100],
            "comentario": comentario,
            "max_ret": max_ret,
            "timeout": timeout_seg,
        },
    )
    con.execute(
        text("""
            INSERT INTO Control.Comando_Ejecucion
                (ID_Corrida, Tipo_Comando, Iniciado_Por, Comentario,
                 Max_Reintentos, Timeout_Seg, Estado_Cmd, Fecha_Comando)
            VALUES
                (:id, 'INICIAR', :usuario, :comentario,
                 :max_ret, :timeout, 'PENDIENTE', SYSUTCDATETIME())
        """),
        {
            "id": id_corrida,
            "usuario": iniciado_por[:100],
            "comentario": comentario,
            "max_ret": max_ret,
            "timeout": timeout_seg,
        },
    )
    return id_corrida


def disparar_programacion_manual(id_programacion: int, usuario: str) -> dict:
    """Encola inmediatamente una corrida con la configuración de la programación dada."""
    prog = obtener_programacion(id_programacion)
    if prog is None:
        raise ErrorRecursoNoEncontrado()

    try:
        with obtener_engine().begin() as con:
            id_corrida = _encolar_corrida_en_transaccion(con, prog, iniciado_por=usuario)
            con.execute(
                text("""
                    UPDATE Control.Programacion_ETL
                    SET Ultima_Ejecucion_UTC = SYSUTCDATETIME(),
                        Ultima_Corrida_ID    = :corrida,
                        Ultimo_Estado        = 'MANUAL'
                    WHERE ID_Programacion = :id
                """),
                {"corrida": id_corrida, "id": id_programacion},
            )
    except SQLAlchemyError:
        log.exception("Error al disparar programación manual", extra={"id_programacion": id_programacion})
        raise ErrorBaseDatos()

    return {
        "id_corrida": id_corrida,
        "id_log": None,
        "iniciado_por": usuario,
        "fecha_inicio": datetime.now(tz=timezone.utc),
        "estado": "PENDIENTE",
    }


def _procesar_una_programacion_vencida(ventana_misfire_seg: int) -> bool:
    """
    Reclama atómicamente 1 programación vencida (UPDLOCK, READPAST, ROWLOCK) y:
      - Si superó la ventana de misfire → re-ancla Proxima_Ejecucion_UTC sin disparar.
      - Si Evitar_Solapamiento=1 y hay corrida activa/pendiente → omite y avanza.
      - En caso contrario → encola Corrida + Comando y avanza Proxima_Ejecucion_UTC.
    Retorna True si encontró y procesó una fila, False si no hay más vencidas.
    """
    with obtener_engine().begin() as con:
        fila = con.execute(
            text(f"""
                SELECT TOP (1)
                    ID_Programacion       AS id_programacion,
                    Nombre                AS nombre,
                    Descripcion           AS descripcion,
                    Activo                AS activo,
                    Tipo_Frecuencia       AS tipo_frecuencia,
                    Zona_Horaria          AS zona_horaria,
                    Hora_Ejecucion        AS hora_ejecucion,
                    Dias_Semana           AS dias_semana,
                    Intervalo_Horas       AS intervalo_horas,
                    Modo_Ejecucion        AS modo_ejecucion,
                    Facts_JSON            AS facts_json,
                    Incluir_Dependencias  AS incluir_dependencias,
                    Refrescar_Gold        AS refrescar_gold,
                    Forzar_Relectura      AS forzar_relectura,
                    Max_Reintentos        AS max_reintentos,
                    Timeout_Seg           AS timeout_seg,
                    Evitar_Solapamiento   AS evitar_solapamiento,
                    Ultima_Ejecucion_UTC  AS ultima_ejecucion_utc,
                    Proxima_Ejecucion_UTC AS proxima_ejecucion_utc,
                    Ultima_Corrida_ID     AS ultima_corrida_id,
                    Ultimo_Estado         AS ultimo_estado,
                    Creado_Por            AS creado_por,
                    Actualizado_Por       AS actualizado_por,
                    Creado_En_UTC         AS creado_en_utc,
                    Actualizado_En_UTC    AS actualizado_en_utc,
                    DATEDIFF(SECOND, Proxima_Ejecucion_UTC, SYSUTCDATETIME()) AS atraso_seg
                FROM Control.Programacion_ETL WITH (UPDLOCK, READPAST, ROWLOCK)
                WHERE Activo = 1
                  AND Proxima_Ejecucion_UTC IS NOT NULL
                  AND Proxima_Ejecucion_UTC <= SYSUTCDATETIME()
                ORDER BY Proxima_Ejecucion_UTC ASC, ID_Programacion ASC
            """)
        ).fetchone()
        if not fila:
            return False

        prog = _fila_a_dict(fila)
        atraso_seg = int(prog.pop("atraso_seg", 0) or 0)
        siguiente_utc = calcular_proxima_ejecucion_utc(
            prog["tipo_frecuencia"],
            hora_ejecucion=prog.get("hora_ejecucion"),
            dias_semana=prog.get("dias_semana"),
            intervalo_horas=prog.get("intervalo_horas"),
            zona_horaria=prog.get("zona_horaria") or _ZONA_DEFAULT,
        )

        # 1. Misfire fuera de ventana de gracia → re-anclar sin tormenta de disparos
        if atraso_seg > ventana_misfire_seg:
            con.execute(
                text("""
                    UPDATE Control.Programacion_ETL
                    SET Proxima_Ejecucion_UTC = :sig,
                        Ultimo_Estado         = 'OMITIDO_VENCIDO'
                    WHERE ID_Programacion = :id
                """),
                {"sig": siguiente_utc, "id": prog["id_programacion"]},
            )
            log.warning(
                "[SCHEDULER] Programación vencida fuera de ventana (%ds > %ds) — re-anclada",
                atraso_seg,
                ventana_misfire_seg,
                extra={"id_programacion": prog["id_programacion"], "proxima_utc": str(siguiente_utc)},
            )
            return True

        # 2. Anti-solapamiento (catchup=False)
        if prog["evitar_solapamiento"]:
            hay_activa = con.execute(
                text("""
                    SELECT 1
                    WHERE EXISTS (
                        SELECT 1 FROM Control.Corrida
                        WHERE Estado IN ('PENDIENTE', 'EJECUTANDO')
                    )
                    OR EXISTS (
                        SELECT 1 FROM Control.Bloqueo_Ejecucion
                        WHERE ID_Lock = 1
                          AND ID_Corrida_Activa IS NOT NULL
                          AND DATEDIFF(SECOND, Heartbeat, SYSUTCDATETIME()) <= 120
                    )
                """)
            ).fetchone()
            if hay_activa is not None:
                con.execute(
                    text("""
                        UPDATE Control.Programacion_ETL
                        SET Proxima_Ejecucion_UTC = :sig,
                            Ultimo_Estado         = 'OMITIDO_SOLAPAMIENTO'
                        WHERE ID_Programacion = :id
                    """),
                    {"sig": siguiente_utc, "id": prog["id_programacion"]},
                )
                log.info(
                    "[SCHEDULER] Programación omitida por corrida activa en curso",
                    extra={"id_programacion": prog["id_programacion"], "proxima_utc": str(siguiente_utc)},
                )
                return True

        # 3. Encolar corrida + comando atómicamente y avanzar Proxima_Ejecucion_UTC
        id_corrida = _encolar_corrida_en_transaccion(
            con,
            prog,
            iniciado_por=f"scheduler:{prog['id_programacion']}",
        )
        con.execute(
            text("""
                UPDATE Control.Programacion_ETL
                SET Proxima_Ejecucion_UTC = :sig,
                    Ultima_Ejecucion_UTC  = SYSUTCDATETIME(),
                    Ultima_Corrida_ID     = :corrida,
                    Ultimo_Estado         = 'ENCOLADO'
                WHERE ID_Programacion = :id
            """),
            {"sig": siguiente_utc, "corrida": id_corrida, "id": prog["id_programacion"]},
        )
        log.info(
            "[SCHEDULER] Corrida programada encolada",
            extra={
                "id_programacion": prog["id_programacion"],
                "id_corrida": id_corrida,
                "proxima_utc": str(siguiente_utc),
            },
        )
        return True


def procesar_programaciones_vencidas(
    ventana_misfire_seg: int = VENTANA_MISFIRE_SEG_DEFAULT,
    max_por_ciclo: int = 10,
) -> int:
    """
    Evalúa y procesa programaciones vencidas en Control.Programacion_ETL.
    Degrada silenciosamente si la tabla aún no fue migrada (error SQL 208).
    """
    procesadas = 0
    try:
        for _ in range(max_por_ciclo):
            if not _procesar_una_programacion_vencida(ventana_misfire_seg):
                break
            procesadas += 1
    except SQLAlchemyError as exc:
        if "Invalid object name" in str(exc) or "208" in str(exc):
            return 0
        log.warning("[SCHEDULER] Error evaluando programaciones vencidas", exc_info=True)
    return procesadas
