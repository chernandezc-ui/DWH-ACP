"""
repositorios/repo_cuarentena.py
================================
Todas las consultas SQL relacionadas con MDM.Cuarentena.

Contrato:
- Recibe parámetros tipados.
- Retorna dicts o structs simples.
- Propaga ErrorBaseDatos o ErrorRecursoNoEncontrado según corresponda.
"""

from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from nucleo.conexion import obtener_engine
from nucleo.excepciones import ErrorBaseDatos, ErrorRecursoNoEncontrado
from nucleo.logging import obtener_logger

log = obtener_logger(__name__)


def listar_pendientes(
    pagina: int = 1,
    tamano: int = 20,
    tabla_filtro: str | None = None,
    estado_filtro: str | None = "PENDIENTE",
    id_registro: str | None = None,
) -> dict:
    """
    Lista registros de MDM.Cuarentena con paginación server-side.
    Soporta filtro opcional por id_registro para inspección individual.

    Retorna: {total, pagina, tamano, datos: list[dict]}
    """
    offset = (pagina - 1) * tamano
    parametros: dict = {"offset": offset, "tamano": tamano}
    clausula_filtro = ""
    if tabla_filtro:
        clausula_filtro += " AND Tabla_Origen LIKE :tabla_filtro"
        parametros["tabla_filtro"] = f"%{tabla_filtro}%"
    if id_registro:
        clausula_filtro += " AND CAST(ID_Cuarentena AS VARCHAR(30)) = :id_registro"
        parametros["id_registro"] = str(id_registro).strip()

    clausula_estado = ""
    if estado_filtro:
        clausula_estado = "WHERE Estado = :estado_filtro"
        parametros["estado_filtro"] = estado_filtro
    else:
        clausula_estado = "WHERE 1=1"

    try:
        with obtener_engine().connect() as con:
            total_row = con.execute(
                text(f"""
                    SELECT COUNT(*) AS total
                    FROM MDM.Cuarentena WITH (NOLOCK)
                    {clausula_estado}
                    {clausula_filtro}
                """),
                parametros,
            ).fetchone()
            total = int(total_row._mapping["total"]) if total_row else 0

            if total == 0:
                return {"total": 0, "pagina": pagina, "tamano": tamano, "datos": []}

            filas = con.execute(
                text(f"""
                    SELECT
                        CAST(ID_Cuarentena AS VARCHAR(30)) AS id_registro,
                        Tabla_Origen        AS tabla_origen,
                        Campo_Origen        AS columna_origen,
                        Valor_Recibido      AS valor_raw,
                        Valor_Corregido     AS valor_corregido,
                        NULL                AS nombre_archivo,
                        CONVERT(VARCHAR(19), Fecha_Ingreso, 120) AS fecha_ingreso,
                        Estado              AS estado,
                        Motivo              AS motivo,
                        ID_Registro_Origen  AS id_registro_origen
                    FROM MDM.Cuarentena WITH (NOLOCK)
                    {clausula_estado}
                    {clausula_filtro}
                    ORDER BY Fecha_Ingreso DESC, ID_Cuarentena DESC
                    OFFSET :offset ROWS FETCH NEXT :tamano ROWS ONLY
                """),
                parametros,
            ).fetchall()

        return {
            "total":  total,
            "pagina": pagina,
            "tamano": tamano,
            "datos":  [dict(f._mapping) for f in filas],
        }
    except SQLAlchemyError:
        log.exception("Error al listar cuarentena")
        raise ErrorBaseDatos()


def contar_por_estado() -> dict[str, int]:
    """
    Devuelve el conteo de registros agrupado por Estado.
    Retorna: {"PENDIENTE": N, "RESUELTO": M, "DESCARTADO": K, ...}
    """
    try:
        with obtener_engine().connect() as con:
            filas = con.execute(
                text(
                    "SELECT Estado, COUNT(*) AS total "
                    "FROM MDM.Cuarentena WITH (NOLOCK) "
                    "GROUP BY Estado"
                )
            ).fetchall()
        return {fila.Estado: fila.total for fila in filas}
    except SQLAlchemyError:
        log.exception("Error al contar registros de cuarentena por estado")
        raise ErrorBaseDatos()


def marcar_resuelto(
    tabla_origen: str,
    id_registro: str,
    valor_canonico: str,
    analista: str,
    fecha_resolucion: datetime | None = None,
) -> int:
    """
    Marca un registro como RESUELTO.
    Retorna rowcount (0 si no encontró el registro PENDIENTE).
    """
    fecha = fecha_resolucion or datetime.now(tz=timezone.utc)
    try:
        with obtener_engine().begin() as con:
            resultado = con.execute(
                text("""
                    UPDATE MDM.Cuarentena
                    SET
                        Estado            = 'RESUELTO',
                        Valor_Corregido   = :valor_canonico,
                        Aprobado_Por      = :analista,
                        Fecha_Resolucion  = :fecha_resolucion
                    WHERE ID_Cuarentena = :id_registro
                      AND Tabla_Origen  = :tabla_origen
                      AND Estado        = 'PENDIENTE'
                """),
                {
                    "id_registro":      id_registro,
                    "tabla_origen":     tabla_origen,
                    "valor_canonico":   valor_canonico,
                    "analista":         analista,
                    "fecha_resolucion": fecha,
                },
            )
            return resultado.rowcount
    except SQLAlchemyError:
        log.exception("Error al resolver cuarentena", extra={"id_registro": id_registro})
        raise ErrorBaseDatos()


def marcar_descartado(
    tabla_origen: str,
    id_registro: str,
    analista: str,
    fecha_resolucion: datetime | None = None,
) -> int:
    """
    Marca un registro como DESCARTADO.
    Retorna rowcount (0 si no encontró el registro PENDIENTE).
    """
    fecha = fecha_resolucion or datetime.now(tz=timezone.utc)
    try:
        with obtener_engine().begin() as con:
            resultado = con.execute(
                text("""
                    UPDATE MDM.Cuarentena
                    SET
                        Estado            = 'DESCARTADO',
                        Aprobado_Por      = :analista,
                        Fecha_Resolucion  = :fecha_resolucion
                    WHERE ID_Cuarentena = :id_registro
                      AND Tabla_Origen  = :tabla_origen
                      AND Estado        = 'PENDIENTE'
                """),
                {
                    "id_registro":      id_registro,
                    "tabla_origen":     tabla_origen,
                    "analista":         analista,
                    "fecha_resolucion": fecha,
                },
            )
            return resultado.rowcount
    except SQLAlchemyError:
        log.exception("Error al descartar cuarentena", extra={"id_registro": id_registro})
        raise ErrorBaseDatos()
def obtener_resumen() -> dict:
    """
    Retorna el conteo de registros agrupados por estado.
    Útil para badges en la UI sin descargar toda la data.
    """
    try:
        with obtener_engine().connect() as con:
            filas = con.execute(
                text("""
                    SELECT
                        Estado   AS estado,
                        COUNT(*) AS total
                    FROM MDM.Cuarentena WITH (NOLOCK)
                    GROUP BY Estado
                    OPTION (RECOMPILE)
                """)
            ).fetchall()

        resumen = {"PENDIENTE": 0, "RESUELTO": 0, "DESCARTADO": 0, "TOTAL": 0}
        total_acumulado = 0
        for fila in filas:
            estado = str(fila._mapping["estado"]).upper()
            cantidad = int(fila._mapping["total"])
            resumen[estado] = cantidad
            total_acumulado += cantidad

        resumen["TOTAL"] = total_acumulado
        return resumen
    except SQLAlchemyError:
        log.exception("Error al obtener resumen de cuarentena")
        raise ErrorBaseDatos()


# ── Contexto visual de cuarentena (fila real en Bronce + fila original) ───────

_COLS_TECNICAS_BRONCE = frozenset({
    "ESTADO_CARGA",
    "FECHA_SISTEMA",
    "FECHA_CARGA",
    "FECHA_INGESTA",
    "ID_LOTE",
    "FILA_EXCEL",
    "HASH_REGISTRO",
})


def _serializar_valor_celda(valor):
    if valor is None:
        return None
    if isinstance(valor, (bool, int, float, str)):
        return valor
    if hasattr(valor, "isoformat"):
        return valor.isoformat()
    return str(valor)


def _serializar_fila(mapping) -> dict:
    return {str(k): _serializar_valor_celda(v) for k, v in dict(mapping).items()}


def clasificar_incidencia(
    motivo: str | None,
    columna_origen: str | None,
    valor_raw: str | None,
) -> dict:
    """
    Clasifica una incidencia de MDM.Cuarentena y desglosa columnas/valores
    compuestos ('col1,col2' + 'val1 | val2') para mostrarlos sin truncar.
    """
    m = (motivo or "").lower()
    col_str = (columna_origen or "").strip()
    val_str = (valor_raw or "").strip()

    if "duplicad" in m:
        tipo_error = "DUPLICADO"
    elif any(
        kw in m or kw in col_str.lower()
        for kw in ("geograf", "cama", "modulo", "módulo", "turno", "submodulo", "personal", "operario", "dni", "campa")
    ):
        tipo_error = "GEOGRAFIA_MAESTRO"
    elif any(
        kw in m
        for kw in ("nulo", "null", "vacío", "vacio", "rango", "negativ", "fecha", "formato", "numér", "numer", "mayor", "menor", "regla", "inválid", "invalid")
    ):
        tipo_error = "REGLA_DQ"
    else:
        tipo_error = "HOMOLOGACION"

    columnas = [c.strip() for c in col_str.split(",") if c.strip()]
    valores = [v.strip() for v in val_str.split("|")] if "|" in val_str else ([val_str] if val_str else [])

    pares: list[dict[str, str]] = []
    if len(columnas) > 1 or len(valores) > 1:
        total = max(len(columnas), len(valores))
        for i in range(total):
            campo = columnas[i] if i < len(columnas) else f"Campo #{i + 1}"
            valor = valores[i] if i < len(valores) else "—"
            pares.append({"campo": campo, "valor": valor})
    elif columnas or valores:
        pares.append({
            "campo": columnas[0] if columnas else "Campo",
            "valor": valores[0] if valores else "—",
        })

    return {
        "tipo_error": tipo_error,
        "columnas_afectadas": columnas,
        "pares_clave_valor": pares,
    }


def _resolver_tabla_bronce(con, tabla_origen: str | None) -> str | None:
    """Valida contra INFORMATION_SCHEMA que tabla_origen exista en esquema Bronce."""
    if not tabla_origen:
        return None
    limpia = tabla_origen.strip()
    if "." in limpia:
        esq, nombre = limpia.split(".", 1)
        if esq.strip().lower() != "bronce":
            return None
        nombre = nombre.strip("[] ")
    else:
        nombre = limpia.strip("[] ")
    if not nombre:
        return None

    fila = con.execute(
        text("""
            SELECT TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = 'Bronce' AND TABLE_NAME = :nombre
        """),
        {"nombre": nombre},
    ).fetchone()
    return str(fila[0]) if fila else None


def _obtener_pk_y_columnas_bronce(con, tabla_bronce: str) -> tuple[str | None, list[str]]:
    cols_rows = con.execute(
        text("""
            SELECT COLUMN_NAME
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = 'Bronce' AND TABLE_NAME = :nombre
            ORDER BY ORDINAL_POSITION
        """),
        {"nombre": tabla_bronce},
    ).fetchall()
    columnas = [str(r[0]) for r in cols_rows]
    if not columnas:
        return None, []

    id_row = con.execute(
        text("""
            SELECT name
            FROM sys.identity_columns
            WHERE object_id = OBJECT_ID(:obj)
        """),
        {"obj": f"Bronce.{tabla_bronce}"},
    ).fetchone()
    if id_row:
        return str(id_row[0]), columnas

    for c in columnas:
        if c.upper().startswith("ID_"):
            return c, columnas
    return columnas[0], columnas


def _buscar_fila_original_duplicada(
    con,
    tabla_bronce: str,
    pk_col: str,
    columnas_bronce: list[str],
    fila_bronce: dict,
    id_origen: int,
) -> tuple[dict | None, list[str]]:
    """
    Para registros DUPLICADO, busca en Bronce.<tabla> la fila hermana conservada
    (distinto PK, mismos valores de negocio, priorizando Estado_Carga='PROCESADO').
    Retorna (fila_original, columnas_coincidentes).
    """
    candidatas: list[str] = []
    for col in columnas_bronce:
        if col == pk_col or col.upper() in _COLS_TECNICAS_BRONCE:
            continue
        val = fila_bronce.get(col)
        if val is not None and str(val).strip() != "":
            candidatas.append(col)
        if len(candidatas) >= 8:
            break

    if not candidatas:
        return None, []

    where_parts = [f"[{pk_col}] <> :id_origen"]
    params: dict = {"id_origen": id_origen}
    for idx, col in enumerate(candidatas):
        p_name = f"v_{idx}"
        where_parts.append(f"CAST([{col}] AS NVARCHAR(400)) = :{p_name}")
        params[p_name] = str(fila_bronce[col])

    tiene_estado = any(c.upper() == "ESTADO_CARGA" for c in columnas_bronce)
    order_clause = (
        f"CASE WHEN Estado_Carga = 'PROCESADO' THEN 0 ELSE 1 END, [{pk_col}] ASC"
        if tiene_estado
        else f"[{pk_col}] ASC"
    )

    try:
        fila_dup = con.execute(
            text(f"""
                SELECT TOP (1) *
                FROM [Bronce].[{tabla_bronce}] WITH (NOLOCK)
                WHERE {' AND '.join(where_parts)}
                ORDER BY {order_clause}
            """),
            params,
        ).fetchone()
    except SQLAlchemyError:
        return None, []

    if not fila_dup:
        return None, []

    original = _serializar_fila(fila_dup._mapping)
    coincidentes = [
        c for c in candidatas
        if str(original.get(c, "")) == str(fila_bronce.get(c, ""))
    ]
    return original, coincidentes


def _resolver_valor_legible_dimension(con, campo: str, valor: str) -> str | None:
    """
    Traduce llaves sustitutas DWH (ID_Geografia, ID_Variedad, ID_Tiempo,
    ID_Condicion_Cultivo, ID_Personal, ID_Campana) a texto legible para el usuario.
    """
    c_low = campo.strip().lower()
    v_str = valor.strip()
    if not v_str or v_str == "—":
        return None

    # ID_Tiempo: YYYYMMDD → DD/MM/YYYY (sin tocar BD)
    if c_low == "id_tiempo" and len(v_str) == 8 and v_str.isdigit():
        return f"{v_str[6:8]}/{v_str[4:6]}/{v_str[0:4]}"

    if not v_str.isdigit():
        return None
    id_num = int(v_str)

    try:
        if c_low == "id_variedad":
            fila = con.execute(
                text("SELECT Nombre_Variedad FROM Silver.Dim_Variedad WITH (NOLOCK) WHERE ID_Variedad = :id"),
                {"id": id_num},
            ).fetchone()
            return str(fila[0]) if fila and fila[0] else None

        if c_low in ("id_condicion_cultivo", "id_condicion"):
            fila = con.execute(
                text("""
                    SELECT Certificacion, Sustrato
                    FROM Silver.Dim_Condicion_Cultivo WITH (NOLOCK)
                    WHERE ID_Condicion = :id
                """),
                {"id": id_num},
            ).fetchone()
            if fila:
                partes = [str(p).strip() for p in (fila[0], fila[1]) if p and str(p).strip()]
                return " · ".join(partes) if partes else None

        if c_low == "id_geografia":
            fila = con.execute(
                text("""
                    SELECT TOP (1)
                        fn.Fundo,
                        sc.Sector,
                        md.Modulo,
                        tr.Turno,
                        vl.Valvula,
                        cm.Cama_Normalizada
                    FROM Silver.Dim_Geografia g WITH (NOLOCK)
                    LEFT JOIN Silver.Dim_Fundo_Catalogo fn WITH (NOLOCK) ON g.ID_Fundo_Catalogo = fn.ID_Fundo_Catalogo
                    LEFT JOIN Silver.Dim_Sector_Catalogo sc WITH (NOLOCK) ON g.ID_Sector_Catalogo = sc.ID_Sector_Catalogo
                    LEFT JOIN Silver.Dim_Modulo_Catalogo md WITH (NOLOCK) ON g.ID_Modulo_Catalogo = md.ID_Modulo_Catalogo
                    LEFT JOIN Silver.Dim_Turno_Catalogo tr WITH (NOLOCK) ON g.ID_Turno_Catalogo = tr.ID_Turno_Catalogo
                    LEFT JOIN Silver.Dim_Valvula_Catalogo vl WITH (NOLOCK) ON g.ID_Valvula_Catalogo = vl.ID_Valvula_Catalogo
                    LEFT JOIN Silver.Dim_Cama_Catalogo cm WITH (NOLOCK) ON g.ID_Cama_Catalogo = cm.ID_Cama_Catalogo
                    WHERE g.ID_Geografia = :id
                """),
                {"id": id_num},
            ).fetchone()
            if fila:
                etiquetas = [
                    ("Fundo", fila[0]),
                    ("Sec", fila[1]),
                    ("Mód", fila[2]),
                    ("Tur", fila[3]),
                    ("Vál", fila[4]),
                    ("Cama", fila[5]),
                ]
                partes = [
                    f"{val}" if lbl == "Fundo" else f"{lbl} {val}"
                    for lbl, val in etiquetas
                    if val is not None and str(val).strip() not in ("", "N/A", "SIN CAMA", "SIN VALVULA")
                ]
                return " · ".join(partes) if partes else None

        if c_low == "id_personal":
            fila = con.execute(
                text("SELECT Nombre_Completo, DNI FROM Silver.Dim_Personal WITH (NOLOCK) WHERE ID_Personal = :id"),
                {"id": id_num},
            ).fetchone()
            if fila and fila[0]:
                return f"{fila[0]} ({fila[1]})" if fila[1] else str(fila[0])

        if c_low == "id_campana":
            fila = con.execute(
                text("SELECT Codigo_Campana FROM Silver.Dim_Campana WITH (NOLOCK) WHERE ID_Campana = :id"),
                {"id": id_num},
            ).fetchone()
            return str(fila[0]) if fila and fila[0] else None
    except SQLAlchemyError:
        return None
    return None


def _enriquecer_pares_con_dimensiones(con, pares: list[dict]) -> list[dict]:
    enriquecidos: list[dict] = []
    for par in pares:
        legible = _resolver_valor_legible_dimension(con, par["campo"], par["valor"])
        enriquecidos.append({**par, "valor_legible": legible})
    return enriquecidos


def obtener_contexto_registro(registro: dict) -> dict:
    """
    Construye el contexto visual completo de un registro en MDM.Cuarentena:
      - Clasificación (DUPLICADO | HOMOLOGACION | GEOGRAFIA_MAESTRO | REGLA_DQ)
      - Pares Campo ↔ Valor sin truncar y traducidos a texto legible (dimensiones Silver)
      - Fila real en Bronce.<tabla> (y fila original hermana si es DUPLICADO)
      - Lista de columnas exactas a resaltar en la tabla del modal
    """
    base = clasificar_incidencia(
        motivo=registro.get("motivo"),
        columna_origen=registro.get("columna_origen"),
        valor_raw=registro.get("valor_raw"),
    )
    contexto: dict = {
        **base,
        "tabla_bronce_resuelta": None,
        "columna_pk_bronce": None,
        "columnas_resaltadas_bronce": [],
        "fila_bronce": None,
        "fila_original": None,
    }

    id_origen = registro.get("id_registro_origen")
    tabla_origen = registro.get("tabla_origen")

    try:
        with obtener_engine().connect() as con:
            # Traducir siempre llaves sustitutas (ID_Geografia, ID_Variedad, ID_Tiempo, etc.)
            contexto["pares_clave_valor"] = _enriquecer_pares_con_dimensiones(
                con, base["pares_clave_valor"]
            )

            if id_origen is None or not tabla_origen:
                return contexto

            tabla_bronce = _resolver_tabla_bronce(con, tabla_origen)
            if not tabla_bronce:
                return contexto
            pk_col, columnas_bronce = _obtener_pk_y_columnas_bronce(con, tabla_bronce)
            if not pk_col:
                return contexto

            fila = con.execute(
                text(f"SELECT TOP (1) * FROM [Bronce].[{tabla_bronce}] WITH (NOLOCK) WHERE [{pk_col}] = :id_orig"),
                {"id_orig": int(id_origen)},
            ).fetchone()
            if not fila:
                return contexto

            fila_dict = _serializar_fila(fila._mapping)
            contexto["tabla_bronce_resuelta"] = f"Bronce.{tabla_bronce}"
            contexto["columna_pk_bronce"] = pk_col
            contexto["fila_bronce"] = fila_dict

            # Determinar columnas de Bronce que coinciden con columnas_afectadas
            afectadas_lower = {c.lower() for c in base["columnas_afectadas"]}
            resaltadas = [
                c for c in columnas_bronce
                if c.lower() in afectadas_lower
                or any(a.replace("id_", "") in c.lower() for a in afectadas_lower if len(a) >= 4)
            ]

            if base["tipo_error"] == "DUPLICADO":
                fila_orig, coincidentes = _buscar_fila_original_duplicada(
                    con, tabla_bronce, pk_col, columnas_bronce, fila_dict, int(id_origen)
                )
                contexto["fila_original"] = fila_orig
                if coincidentes:
                    resaltadas = list(dict.fromkeys(resaltadas + coincidentes))

            contexto["columnas_resaltadas_bronce"] = resaltadas
    except SQLAlchemyError:
        log.warning(
            "No se pudo cargar fila de contexto en Bronce",
            extra={"tabla_origen": tabla_origen, "id_registro_origen": id_origen},
            exc_info=True,
        )

    return contexto
