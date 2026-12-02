"""
ETL/silver/facts/_base_processor.py
===================================
Base processor para componentes Silver (Facts).

Implementa des-duplicacion nativa en SQL Server via #Temp Tables
usando CREATE TABLE + executemany, que es el unico metodo confiable
para tablas temporales de sesion en pyodbc/SQLAlchemy.

-- POR QUE NO usamos pandas.to_sql() para #Temp Tables --
pandas.to_sql() crea la tabla en una conexion interna nueva que
SQL Server no puede ver desde la conexion activa del pipeline.
El warning "not found exactly as such" confirma este problema.
La solucion correcta es CREATE TABLE #Temp + executemany en la
misma conexion de la transaccion activa.

-- METODOS DE VALIDACION CON CACHE --
_validar_y_resolver_fecha, _validar_y_resolver_geografia,
_validar_y_resolver_variedad, _validar_y_resolver_personal
encapsulan la logica de lookup + cache que estaba duplicada en
cada fact. Las clases hijas los llaman directamente en _construir_payload.
"""

from __future__ import annotations

import logging
import pandas as pd
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine

from utils import circuit_breaker
from mdm.lookup import (
    obtener_parametros_pipeline,
    obtener_reglas_validacion,
    obtener_id_tiempo,
    obtener_id_geografia,
    obtener_id_variedad,
    obtener_id_personal,
    obtener_id_campana
)
from utils.tipos import a_entero, a_decimal, obtener_valor_raw as _get_raw
from silver.facts._helpers_fact_comunes import leer_bronce_dinamico, parsear_valores_raw

_log = logging.getLogger("ETL_Pipeline")


class BaseFactProcessor:
    # Niveles de calidad del circuit breaker (porcentaje de rechazo real sobre leídos)
    LIMITE_WARNING = circuit_breaker.UMBRAL_WARNING_DEFAULT
    LIMITE_ERROR = circuit_breaker.UMBRAL_ERROR_DEFAULT
    LIMITE_CRITICO = circuit_breaker.UMBRAL_CRITICO_DEFAULT

    def __init__(self, engine: Engine, tabla_origen: str, tabla_destino: str, columna_id: str = None):
        self.engine = engine
        self.tabla_origen = tabla_origen
        self.tabla_destino = tabla_destino
        
        # Cargar configuración real de la base de datos
        self.config_params = obtener_parametros_pipeline(engine)
        self.reglas_dq = obtener_reglas_validacion(engine)
        
        # Prioridad: 1. Parametro explicito, 2. Guess por nombre de tabla
        self.columna_id = columna_id or f"ID_{self.tabla_origen.split('.')[-1]}"
        
        self.columnas_clave_unica: list[str] = []
        self.ids_procesados: list[int] = []
        self.ids_rechazados: list[int] = []
        
        self.resumen = {
            'leidos': 0,
            'insertados': 0,
            'rechazados': 0,
            'cuarentena': [],
            'rechazados_ids': [], # Nueva estructura para reporte de calidad refinado
            'resueltos_por_tiebreaker': 0,  # Duplicados intra-batch resueltos por timestamp
        }
        
        # Cache interna para lookups frecuentes
        self._cache_personal: dict[str, int | None] = {}
        self._cache_variedades: dict[str, int | None] = {}
        self._cache_geografia: dict[tuple, dict | None] = {}
        self._cache_tiempo: dict[Any, int | None] = {}

    def registrar_rechazo(
        self,
        id_origen: int,
        columna: str,
        valor: Any,
        motivo: str,
        tipo_regla: str = 'DQ',
        severidad: str = 'ALTO',
        fila: dict | None = None,
        es_duplicado_interno: bool = False,
    ) -> None:
        """
        Registra un rechazo en el resumen y lo prepara para la tabla MDM.Cuarentena.
        """
        # Si tenemos la fila, intentamos extraer el nombre del archivo para dar contexto
        contexto_archivo = ""
        if fila is not None:
            nombre_archivo = None
            if isinstance(fila, dict):
                nombre_archivo = fila.get('Nombre_Archivo')
            elif hasattr(fila, 'get'):
                nombre_archivo = fila.get('Nombre_Archivo')
            elif 'Nombre_Archivo' in fila:
                nombre_archivo = fila['Nombre_Archivo']
            if nombre_archivo:
                contexto_archivo = f"[{nombre_archivo}] "

        self.resumen['rechazados'] = self.resumen.get('rechazados', 0) + 1
        self.resumen['rechazados_ids'].append({
            'id': id_origen,
            'es_duplicado_externo': False,
            'es_duplicado_interno': es_duplicado_interno,
        })
        if id_origen is not None:
            self.ids_rechazados.append(id_origen)
        self.resumen['cuarentena'].append({
            'columna': columna,
            'valor': str(valor) if valor is not None else 'NULL',
            'motivo': f"{contexto_archivo}{motivo}",
            'severidad': severidad,
            'tipo_regla': tipo_regla,
            'id_registro_origen': id_origen,
        })

    # ── utilidades de extraccion y conversion ──────────────────────────────────

    def parsear_raw(self, texto: str | None) -> dict[str, str]:
        """Envuelve parsear_valores_raw de helpers."""
        return parsear_valores_raw(texto)

    def get_raw_val(self, fila: Any, col: str, dict_raw: dict | None = None) -> Any:
        """
        Busca un valor de forma robusta:
        1. En la fila (DataFrame/Dict) con el nombre exacto.
        2. En el dict_raw (Valores_Raw) con el nombre exacto.
        3. En el dict_raw de forma insensible a mayúsculas/minúsculas.
        """
        # 1. Intento exacto en fila
        if hasattr(fila, 'get'):
            val = fila.get(col)
        elif hasattr(fila, col):
            val = getattr(fila, col)
        else:
            val = None
        
        if val is not None and str(val).strip() not in ('', 'None', 'nan'):
            return val

        if not dict_raw:
            return None

        # 2. Intento exacto en dict_raw
        val = dict_raw.get(col)
        if val is not None and str(val).strip() not in ('', 'None', 'nan'):
            return val
        
        # 3. Búsqueda insensible a mayúsculas/minúsculas en dict_raw
        col_lower = col.lower()
        for k, v in dict_raw.items():
            if k.lower() == col_lower:
                if v is not None and str(v).strip() not in ('', 'None', 'nan'):
                    return v
        
        return None

    def a_int(self, valor: Any) -> int | None:
        """Conversion segura a entero."""
        return a_entero(valor)

    def a_decimal(self, valor: Any) -> float | None:
        """Conversion segura a decimal."""
        return a_decimal(valor)

    def leer_bronce(self, columnas_raw: list[str], filtro_estado: bool = True) -> Any:
        """
        Lee la tabla origen usando el helper dinamico. 
        Evita duplicar la logica de SELECT y COLUMN_NAME en cada fact.
        """
        return leer_bronce_dinamico(
            self.engine, 
            self.tabla_origen, 
            self.columna_id, 
            columnas_raw, 
            filtro_estado=filtro_estado
        )

    # ── validaciones con cache (reutilizables por todas las clases hijas) ────────

    def _validar_y_resolver_fecha(
        self,
        id_origen: int,
        valor_fecha: Any,
        dominio: str,
    ) -> Any | None:
        """
        Llama procesar_fecha() + obtener_id_tiempo() con cache interno.
        Registra rechazo automaticamente si la fecha es invalida.
        Retorna el objeto fecha (date/datetime) o None si falla.
        """
        from utils.fechas import procesar_fecha, obtener_id_tiempo

        cache_key = (str(valor_fecha), dominio)
        if cache_key in self._cache_tiempo:
            resultado = self._cache_tiempo[cache_key]
            if resultado is None:
                self.registrar_rechazo(
                    id_origen,
                    columna='Fecha_Raw',
                    valor=valor_fecha,
                    motivo='Fecha invalida o fuera de campana',
                )
            return resultado

        fecha, valida = procesar_fecha(valor_fecha, dominio=dominio)
        if not valida:
            self._cache_tiempo[cache_key] = None
            self.registrar_rechazo(
                id_origen,
                columna='Fecha_Raw',
                valor=valor_fecha,
                motivo='Fecha invalida o fuera de campana',
            )
            return None

        self._cache_tiempo[cache_key] = fecha
        return fecha

    def _resolver_geografia_base(
        self,
        fundo: Any,
        sector: Any,
        modulo: Any,
        turno: Any = None,
        valvula: Any = None,
        cama: Any = None,
    ) -> dict | None:
        from mdm.lookup import resolver_geografia
        return resolver_geografia(fundo, sector, modulo, self.engine, turno=turno, valvula=valvula, cama=cama)

    def _validar_y_resolver_geografia(
        self,
        id_origen: int,
        fundo: Any,
        modulo_raw: Any,
        turno: Any = None,
        valvula: Any = None,
        cama: Any = None,
        sector: Any = None,
    ) -> dict | None:
        """
        Llama es_test_block() + normalizar_modulo() + resolver_geografia() con cache.
        Registra rechazo automaticamente si la geografia no se resuelve.
        Retorna el dict resultado_geo (con 'id_geografia') o None si falla.

        sector es opcional y mantenido como keyword-only para compatibilidad
        con facts que no lo traen (la mayoria). Solo Conteo_Fenologico lo usa.
        """
        from utils.texto import es_test_block, normalizar_modulo
        from silver.facts._helpers_fact_comunes import motivo_cuarentena_geografia

        modulo = normalizar_modulo(modulo_raw)
        cache_key = (str(fundo), str(sector), str(modulo), str(turno), str(valvula), str(cama))

        if cache_key in self._cache_geografia:
            resultado = self._cache_geografia[cache_key]
            if resultado is None or not resultado.get('id_geografia'):
                self.registrar_rechazo(
                    id_origen,
                    columna='Modulo_Raw',
                    valor=f"Fundo={fundo} | Sector={sector} | Modulo={modulo_raw} | Turno={turno} | Valvula={valvula}",
                    motivo=motivo_cuarentena_geografia(resultado or {}),
                    tipo_regla='MDM',
                )
                return None
            return resultado

        resultado = self._resolver_geografia_base(fundo, sector, modulo, turno=turno, valvula=valvula, cama=cama)
        self._cache_geografia[cache_key] = resultado

        if not resultado or not resultado.get('id_geografia'):
            self.registrar_rechazo(
                id_origen,
                columna='Modulo_Raw',
                valor=f"Fundo={fundo} | Sector={sector} | Modulo={modulo_raw} | Turno={turno} | Valvula={valvula}",
                motivo=motivo_cuarentena_geografia(resultado or {}),
                tipo_regla='MDM',
            )
            return None

        return resultado

    def _validar_y_resolver_variedad(
        self,
        id_origen: int,
        variedad_canonica: Any,
        variedad_raw: Any = None,
    ) -> int | None:
        """
        Llama obtener_id_variedad() con cache interno.
        Registra rechazo automaticamente si no hay match en Dim_Variedad.
        Retorna ID_Variedad (int) o None si falla.
        """
        from mdm.lookup import obtener_id_variedad

        cache_key = str(variedad_canonica)
        if cache_key in self._cache_variedades:
            id_var = self._cache_variedades[cache_key]
            if id_var is None:
                self.registrar_rechazo(
                    id_origen,
                    columna='Variedad_Raw',
                    valor=variedad_raw if variedad_raw is not None else variedad_canonica,
                    motivo='Variedad sin match en Dim_Variedad',
                    tipo_regla='MDM',
                )
            return id_var

        id_var = obtener_id_variedad(variedad_canonica, self.engine)
        self._cache_variedades[cache_key] = id_var

        if not id_var:
            self.registrar_rechazo(
                id_origen,
                columna='Variedad_Raw',
                valor=variedad_raw if variedad_raw is not None else variedad_canonica,
                motivo='Variedad sin match en Dim_Variedad',
                tipo_regla='MDM',
            )
            return None

        return id_var

    def _validar_y_resolver_personal(
        self,
        valor_dni: Any,
    ) -> int | None:
        """
        Llama procesar_dni() + obtener_id_personal() con cache interno.
        NO registra rechazo: personal ausente es aceptable (retorna None/-1).
        Retorna ID_Personal (int) o None si el DNI no es resolvible.
        """
        from utils.dni import procesar_dni
        from mdm.lookup import obtener_id_personal

        cache_key = str(valor_dni)
        if cache_key in self._cache_personal:
            return self._cache_personal[cache_key]

        dni, _ = procesar_dni(valor_dni)
        id_personal = obtener_id_personal(dni, self.engine)
        self._cache_personal[cache_key] = id_personal
        return id_personal

    # ── helpers internos ───────────────────────────────────────────────────────

    def _tipo_sql_para_valor(self, valor: Any) -> str:
        """Infiere el tipo SQL Server para un valor no-nulo (string sin sizing)."""
        import datetime
        if isinstance(valor, bool):
            return "BIT"
        if isinstance(valor, int):
            return "BIGINT"
        if isinstance(valor, float):
            return "FLOAT"
        if isinstance(valor, (datetime.date, datetime.datetime)):
            return "DATETIME2"
        return "NVARCHAR"  # placeholder; el sizing real lo hace _inferir_tipo_columna

    def _inferir_tipo_columna(self, lista_dicts: list[dict], col: str) -> str:
        """
        Devuelve el tipo SQL para 'col' escaneando el batch completo.
        Para strings, dimensiona NVARCHAR al tamaño real (no NVARCHAR(MAX) fijo)
        para permitir fast_executemany sin reventar memoria.
        """
        tipo_no_str = None
        max_len = 0
        for row in lista_dicts:
            val = row.get(col)
            if val is None:
                continue
            if isinstance(val, str):
                if len(val) > max_len:
                    max_len = len(val)
            elif tipo_no_str is None:
                tipo_no_str = self._tipo_sql_para_valor(val)
        if tipo_no_str is not None:
            return tipo_no_str
        if max_len == 0:
            return "NVARCHAR(100)"
        if max_len <= 50:
            return "NVARCHAR(100)"
        if max_len <= 250:
            return "NVARCHAR(500)"
        if max_len <= 1000:
            return "NVARCHAR(2000)"
        if max_len <= 3500:
            return "NVARCHAR(4000)"
        return "NVARCHAR(MAX)"

    def _inferir_tipo_columna_serie(self, serie: pd.Series) -> str:
        """Infiere el tipo SQL Server desde un pd.Series sin escanear dicts en Python."""
        import datetime
        import numpy as np

        if pd.api.types.is_bool_dtype(serie):
            return "BIT"
        if pd.api.types.is_integer_dtype(serie):
            return "BIGINT"
        if pd.api.types.is_float_dtype(serie):
            return "FLOAT"
        if pd.api.types.is_datetime64_any_dtype(serie):
            return "DATETIME2"

        no_nulos = serie.dropna()
        if no_nulos.empty:
            return "NVARCHAR(100)"

        primero = no_nulos.iloc[0]
        if isinstance(primero, (bool, np.bool_)):
            return "BIT"
        if isinstance(primero, (int, np.integer)):
            return "BIGINT"
        if isinstance(primero, (float, np.floating)):
            return "FLOAT"
        if isinstance(primero, (datetime.date, datetime.datetime, pd.Timestamp)):
            return "DATETIME2"

        max_len = int(no_nulos.astype(str).str.len().max() or 0)
        if max_len <= 50:
            return "NVARCHAR(100)"
        if max_len <= 250:
            return "NVARCHAR(500)"
        if max_len <= 1000:
            return "NVARCHAR(2000)"
        if max_len <= 3500:
            return "NVARCHAR(4000)"
        return "NVARCHAR(MAX)"

    @staticmethod
    def _serie_a_lista_python(serie: pd.Series) -> list:
        """Convierte una columna de DataFrame a lista de tipos nativos Python apta para pyodbc."""
        import numpy as np

        if pd.api.types.is_datetime64_any_dtype(serie):
            arr = serie.dt.to_pydatetime()
            if not serie.isna().any():
                return arr.tolist()
            na_mask = serie.isna().to_numpy()
            return [None if na_mask[i] else arr[i] for i in range(len(arr))]

        if pd.api.types.is_bool_dtype(serie):
            if not serie.isna().any():
                return serie.tolist()
            return [None if pd.isna(v) else bool(v) for v in serie.tolist()]

        if pd.api.types.is_integer_dtype(serie):
            if isinstance(serie.dtype, np.dtype) and serie.dtype.kind in ('i', 'u'):
                return serie.tolist()
            return [None if pd.isna(v) else int(v) for v in serie.tolist()]

        if pd.api.types.is_float_dtype(serie):
            return [None if (v != v) else float(v) for v in serie.tolist()]

        vals = serie.where(serie.notna(), None).tolist()
        if pd.api.types.is_string_dtype(serie) and serie.dtype != object:
            return vals

        out = []
        for v in vals:
            if v is None:
                out.append(None)
            elif isinstance(v, pd.Timestamp):
                out.append(v.to_pydatetime())
            elif isinstance(v, np.integer):
                out.append(int(v))
            elif isinstance(v, np.floating):
                out.append(None if (v != v) else float(v))
            elif isinstance(v, np.bool_):
                out.append(bool(v))
            else:
                out.append(v)
        return out

    def _inyectar_id_campana_df(self, df: pd.DataFrame) -> pd.DataFrame:
        """Inyecta ID_Campana vectorialmente resolviendo solo combinaciones únicas."""
        if 'ID_Campana' in df.columns and not df['ID_Campana'].isna().any():
            return df

        from mdm.lookup import obtener_id_campana

        col_fecha = next(
            (c for c in ('Fecha_Evento', 'Fecha', 'Fecha_Cosecha') if c in df.columns),
            None,
        )
        fecha_k = (
            df[col_fecha].astype('string').str.slice(0, 10)
            if col_fecha is not None
            else pd.Series(pd.NA, index=df.index, dtype='string')
        )

        claves_df = pd.DataFrame({
            '_geo': df['ID_Geografia'] if 'ID_Geografia' in df.columns else None,
            '_var': df['ID_Variedad'] if 'ID_Variedad' in df.columns else None,
            '_mod': df['_id_modulo_catalogo'] if '_id_modulo_catalogo' in df.columns else None,
            '_fec': fecha_k,
        }, index=df.index)

        unicos = claves_df.drop_duplicates()
        mapa_campana: dict[tuple, Any] = {}
        for g, v, m, f in zip(
            unicos['_geo'].tolist(),
            unicos['_var'].tolist(),
            unicos['_mod'].tolist(),
            unicos['_fec'].tolist(),
        ):
            g_val = None if pd.isna(g) else g
            v_val = None if pd.isna(v) else v
            m_val = None if pd.isna(m) else m
            f_val = None if pd.isna(f) else str(f)
            mapa_campana[(g_val, v_val, m_val, f_val)] = obtener_id_campana(
                g_val, v_val, f_val, self.engine, id_modulo_catalogo=m_val
            )

        lookup_df = pd.DataFrame(
            [
                {'_geo': k[0], '_var': k[1], '_mod': k[2], '_fec': k[3], '_camp_res': val}
                for k, val in mapa_campana.items()
            ]
        )
        merged = claves_df.merge(lookup_df, on=['_geo', '_var', '_mod', '_fec'], how='left')
        camp_res = pd.Series(merged['_camp_res'].to_numpy(), index=df.index)
        if 'ID_Campana' in df.columns:
            df['ID_Campana'] = df['ID_Campana'].where(df['ID_Campana'].notna(), camp_res)
        else:
            df['ID_Campana'] = camp_res
        return df

    def _limpiar_duplicados_internos_df(self, df: pd.DataFrame) -> pd.DataFrame:
        """Deduplicación intra-batch vectorizada en DataFrame (equivalente a _limpiar_duplicados_internos)."""
        if not self.columnas_clave_unica or df.empty:
            return df

        clave_cols = [c for c in self.columnas_clave_unica if c in df.columns]
        if not clave_cols:
            return df

        tiebreaker = getattr(self, 'columna_tiebreaker_timestamp', None)
        if tiebreaker and tiebreaker in df.columns:
            ts_sort = pd.to_datetime(df[tiebreaker], errors='coerce')
            if getattr(ts_sort.dt, 'tz', None) is not None:
                ts_sort = ts_sort.dt.tz_localize(None)
            ts_sort = ts_sort.fillna(pd.Timestamp('1900-01-01'))

            if 'id_origen_rastreo' in df.columns:
                id_sort = pd.to_numeric(df['id_origen_rastreo'], errors='coerce').fillna(-1).astype('int64')
            else:
                id_sort = pd.Series(-1, index=df.index, dtype='int64')

            df_ordenado = df.assign(_ts_sort_p3=ts_sort, _id_sort_p3=id_sort)
            df_ordenado = df_ordenado.sort_values(
                by=['_ts_sort_p3', '_id_sort_p3'],
                ascending=[False, False],
                kind='mergesort',
            )
            df_limpio = df_ordenado.drop_duplicates(subset=clave_cols, keep='first')
            df_limpio = df_limpio.drop(columns=['_ts_sort_p3', '_id_sort_p3']).reset_index(drop=True)

            resueltos = len(df) - len(df_limpio)
            if resueltos > 0:
                self.resumen['resueltos_por_tiebreaker'] = (
                    self.resumen.get('resueltos_por_tiebreaker', 0) + resueltos
                )
                _log.info(
                    f"[{self.tabla_destino}] Dedup intra-batch vectorizado por tiebreaker "
                    f"'{tiebreaker}': {resueltos} descartado(s), queda la medición más reciente."
                )
            return df_limpio

        dup_mask = df.duplicated(subset=clave_cols, keep='first')
        if dup_mask.any():
            df_dups = df.loc[dup_mask]
            ids_dup_set = set()
            for row in df_dups.to_dict(orient='records'):
                id_origen = row.get('id_origen_rastreo')
                if id_origen is not None and not pd.isna(id_origen):
                    id_int = int(id_origen)
                    ids_dup_set.add(id_int)
                    valor_resumen = " | ".join([str(row.get(c)) for c in clave_cols])
                    self.registrar_rechazo(
                        id_origen=id_int,
                        columna=",".join(self.columnas_clave_unica),
                        valor=valor_resumen,
                        motivo=f"Registro duplicado dentro del mismo archivo para {self.tabla_destino}",
                        tipo_regla='DUPLICADO_INTERNO',
                        severidad='MEDIO',
                        fila=row,
                        es_duplicado_interno=True,
                    )
            if ids_dup_set and self.ids_procesados:
                self.ids_procesados = [i for i in self.ids_procesados if i not in ids_dup_set]

        return df.loc[~dup_mask].reset_index(drop=True)

    def _crear_y_cargar_temp(
        self,
        conexion,
        nombre_temp: str,
        cols_con_tipos: list[tuple[str, str]],
        lista_dicts: list[dict],
        columnas: list[str],
    ) -> None:
        """
        Delega en utils.sql_lotes.crear_e_insertar_temp: crea la #Temp table y
        la carga en la misma sesión/transacción activa del pipeline.

        Centraliza el patrón DROP/CREATE/INSERT que antes estaba duplicado entre
        _crear_tabla_temp_en_sesion + _insertar_en_temp aquí y en sql_lotes.
        """
        from utils.sql_lotes import crear_e_insertar_temp
        datos = [tuple(row.get(c) for c in columnas) for row in lista_dicts]
        crear_e_insertar_temp(conexion, nombre_temp, cols_con_tipos, datos)

    def _limpiar_duplicados_internos(self, lista_dicts: list[dict]) -> list[dict]:
        """
        Detecta duplicados dentro del mismo batch (Excel).

        Si self.columna_tiebreaker_timestamp está definida, aplica la política
        "último timestamp gana": entre filas con la misma clave se conserva la
        de mayor timestamp; los descartados NO van a Cuarentena (son re-mediciones
        legítimas, no errores de datos).

        Sin tiebreaker (comportamiento original): se conserva el primero visto y
        el duplicado se registra como DUPLICADO_INTERNO severidad MEDIO.
        """
        if not self.columnas_clave_unica:
            return lista_dicts

        import pandas as pd
        
        def normalizar_valor_clave(val):
            if val is None or pd.isna(val) or val is pd.NaT:
                return None
            val_str = str(val).strip()
            val_lower = val_str.lower()
            if val_lower in ("none", "nan", "null", "nat", "undefined", ""):
                return None
            try:
                val_float = float(val)
                if val_float.is_integer():
                    return int(val_float)
                return val_float
            except (ValueError, TypeError):
                pass
            return val_str

        def normalizar_ts(ts_val):
            if ts_val is None or pd.isna(ts_val) or ts_val is pd.NaT:
                return pd.Timestamp.min
            try:
                ts_pd = pd.to_datetime(ts_val)
                if pd.isna(ts_pd) or ts_pd is pd.NaT:
                    return pd.Timestamp.min
                if ts_pd.tzinfo is not None:
                    ts_pd = ts_pd.tz_localize(None)
                return ts_pd
            except Exception:
                return pd.Timestamp.min

        tiebreaker = getattr(self, 'columna_tiebreaker_timestamp', None)

        if tiebreaker:
            mejor: dict[tuple, dict] = {}
            score_desempate: dict[tuple, tuple] = {}
            resueltos_por_tiebreaker = 0
            
            for row in lista_dicts:
                clave = tuple(normalizar_valor_clave(row.get(c)) for c in self.columnas_clave_unica)
                ts_norm = normalizar_ts(row.get(tiebreaker))
                
                id_rastreo = -1
                id_raw = row.get('id_origen_rastreo')
                if id_raw is not None:
                    try:
                        id_rastreo = int(id_raw)
                    except (ValueError, TypeError):
                        pass
                
                score_actual = (ts_norm, id_rastreo)
                
                if clave not in mejor:
                    mejor[clave] = row
                    score_desempate[clave] = score_actual
                else:
                    score_previo = score_desempate[clave]
                    if score_actual > score_previo:
                        mejor[clave] = row
                        score_desempate[clave] = score_actual
                    resueltos_por_tiebreaker += 1
                    
            if resueltos_por_tiebreaker:
                self.resumen['resueltos_por_tiebreaker'] = (
                    self.resumen.get('resueltos_por_tiebreaker', 0) + resueltos_por_tiebreaker
                )
                _log.info(
                    f"[{self.tabla_destino}] Dedup intra-batch por tiebreaker "
                    f"'{tiebreaker}': {resueltos_por_tiebreaker} descartado(s), "
                    f"queda la medición más reciente."
                )
            return list(mejor.values())

        # Comportamiento original sin tiebreaker
        vistos = set()
        lista_limpia = []

        for row in lista_dicts:
            clave = tuple(normalizar_valor_clave(row.get(c)) for c in self.columnas_clave_unica)

            if clave in vistos:
                id_origen = row.get("id_origen_rastreo")
                if id_origen is not None:
                    valor_resumen = " | ".join([str(v) for v in clave])
                    self.registrar_rechazo(
                        id_origen=id_origen,
                        columna=",".join(self.columnas_clave_unica),
                        valor=valor_resumen,
                        motivo=f"Registro duplicado dentro del mismo archivo para {self.tabla_destino}",
                        tipo_regla='DUPLICADO_INTERNO',
                        severidad='MEDIO',
                        fila=row,
                        es_duplicado_interno=True,
                    )
                    if id_origen in self.ids_procesados:
                        self.ids_procesados.remove(id_origen)
            else:
                vistos.add(clave)
                lista_limpia.append(row)

        return lista_limpia

    def pre_limpiar_duplicados_batch(self, df: pd.DataFrame, columnas_clave_negocio: list[str]) -> pd.DataFrame:
        """
        Deduplica un DataFrame de Bronce antes de procesarlo, para evitar trabajo en vano.
        Útil para Facts con mucho volumen y duplicados técnicos.
        """
        if df.empty or not columnas_clave_negocio:
            return df
            
        # Detectar la columna de ID (original o alias común)
        col_id_actual = self.columna_id
        if col_id_actual not in df.columns and 'ID_Registro_Origen' in df.columns:
            col_id_actual = 'ID_Registro_Origen'
        elif col_id_actual not in df.columns:
            # Si no hay ID, no podemos trackear el descarte, solo deduplicamos
            _log.warning(f"[{self.tabla_destino}] No se encontró columna ID ({self.columna_id}) para trackear descartes.")
            return df.drop_duplicates(subset=[c for c in columnas_clave_negocio if c in df.columns], keep='first')

        # Aseguramos que las columnas de negocio existen en el DF
        cols_finales = [c for c in columnas_clave_negocio if c in df.columns]
        if not cols_finales:
            return df

        # ── Guarda anti-catastrofe (raiz del bug Tasa_Crecimiento 2026-05) ──
        # Si alguna columna de la clave esta 100% NULL en el batch (tipico de un
        # desfase de esquema enmascarado por columna_sql_dinamica), la clave es
        # degenerada: colapsaria filas legitimas en falsos "duplicados" que se
        # marcarian PROCESADO sin insertarse jamas (perdida silenciosa). Mejor NO
        # deduplicar aqui y dejar que el grano real + WHERE NOT EXISTS resuelvan.
        cols_todo_null = [c for c in cols_finales if df[c].isna().all()]
        if cols_todo_null:
            _log.warning(
                f"[{self.tabla_destino}] pre-dedup OMITIDO: columnas de clave 100%% NULL "
                f"{cols_todo_null} (clave degenerada). Se evita descarte masivo erroneo."
            )
            return df

        # Capturar IDs de los que vamos a descartar (los que NO son el 'first')
        df_duplicados = df[df.duplicated(subset=cols_finales, keep='first')]
        if not df_duplicados.empty:
            ids_a_descartar = df_duplicados[col_id_actual].dropna().unique().tolist()
            self.ids_procesados.extend([int(i) for i in ids_a_descartar])
            _log.info(f"Deduplicación temprana: {len(ids_a_descartar)} IDs marcados para descarte (redundantes).")

            # NUEVO: Enviar cada duplicado descartado a cuarentena
            for _, row in df_duplicados.iterrows():
                id_origen = row.get(col_id_actual)
                if pd.notna(id_origen):
                    valores_clave = " | ".join([str(row.get(c)) for c in cols_finales])
                    self.registrar_rechazo(
                        id_origen=int(id_origen),
                        columna=",".join(cols_finales),
                        valor=valores_clave,
                        motivo=f"Registro duplicado idéntico descartado tempranamente",
                        tipo_regla='DUPLICADO_BRONCE_EXACTO',
                        severidad='BAJO',
                        fila=row.to_dict(),
                        es_duplicado_interno=True
                    )

        # Mantenemos el primero de cada grupo
        df_limpio = df.drop_duplicates(subset=cols_finales, keep='first')
        return df_limpio

    # ── metodo principal ───────────────────────────────────────────────────────

    def _ejecutar_insercion_masiva_segura(
        self,
        contexto: ContextoTransaccionalETL,
        lista_dicts: list[dict] | pd.DataFrame,
        nombre_temp: str,
    ) -> None:
        """
        Deduplicacion y carga masiva en 5 pasos sin consumir RAM del servidor.

        Acepta tanto `list[dict]` (retrocompatible) como `pd.DataFrame` (fast-path
        vectorizado que evita materializar millones de dicts en Python).
        """
        es_df = isinstance(lista_dicts, pd.DataFrame)
        if es_df:
            if lista_dicts.empty:
                return
            _log.info(f"DEBUG: Comenzando _ejecutar_insercion_masiva_segura (DataFrame) para {len(lista_dicts)} registros...")
            df_batch = self._inyectar_id_campana_df(lista_dicts.copy())
            _log.info("DEBUG: Inyección ID_Campana (DF) terminada. Iniciando dedup interno vectorizado...")
            df_limpio = self._limpiar_duplicados_internos_df(df_batch)
            if df_limpio.empty:
                return
            conexion = contexto._conexion_activa()
            todas_cols = list(df_limpio.columns)
            cols_con_tipos: list[tuple[str, str]] = [
                (col, self._inferir_tipo_columna_serie(df_limpio[col]))
                for col in todas_cols
            ]
            total_filas = len(df_limpio)
            lista_dicts_limpia = []
        else:
            if not lista_dicts:
                return
            _log.info(f"DEBUG: Comenzando _ejecutar_insercion_masiva_segura para {len(lista_dicts)} registros...")

            # 0. Inyección automática de ID_Campana (Nueva Arquitectura)
            if any('ID_Campana' not in row for row in lista_dicts):
                from mdm.lookup import obtener_id_campana
                _cache_campana_local: dict[tuple, Any] = {}
                lista_original = lista_dicts
                lista_dicts = []

                for row in lista_original:
                    if 'ID_Campana' not in row:
                        id_geo  = row.get('ID_Geografia')
                        id_var  = row.get('ID_Variedad')
                        id_mod  = row.get('_id_modulo_catalogo')
                        fecha   = row.get('Fecha_Evento') or row.get('Fecha') or row.get('Fecha_Cosecha')
                        fecha_k = str(fecha)[:10] if fecha is not None else None
                        clave   = (id_geo, id_var, id_mod, fecha_k)

                        if clave not in _cache_campana_local:
                            _cache_campana_local[clave] = obtener_id_campana(id_geo, id_var, fecha, self.engine, id_modulo_catalogo=id_mod)

                        id_campana = _cache_campana_local[clave]
                        row['ID_Campana'] = id_campana

                    lista_dicts.append(row)

            _log.info("DEBUG: Inyección ID_Campana terminada. Iniciando limpieza duplicados internos...")
            # 1. Deduplicación interna en memoria (para evitar IntegrityError en el INSERT final)
            lista_dicts_limpia = self._limpiar_duplicados_internos(lista_dicts)

            if not lista_dicts_limpia:
                return

            # Convertir tipos numpy a nativos de Python para evitar fallos de inferencia y de pyodbc
            import numpy as np
            def to_python_type(val):
                if isinstance(val, (np.integer, np.int64, np.int32, np.int16, np.int8)):
                    return int(val)
                if isinstance(val, (np.floating, np.float64, np.float32)):
                    return float(val)
                if isinstance(val, np.bool_):
                    return bool(val)
                if pd.isna(val):
                    return None
                return val

            lista_dicts_limpia = [
                {k: to_python_type(v) for k, v in row.items()}
                for row in lista_dicts_limpia
            ]

            _log.info("DEBUG: Conversión de tipos Python terminada. Listando cols y tipos SQL...")
            conexion = contexto._conexion_activa()
            todas_cols = list(lista_dicts_limpia[0].keys())

            # 2. Inferir tipos SQL escaneando el batch completo por columna
            cols_con_tipos = [
                (col, self._inferir_tipo_columna(lista_dicts_limpia, col))
                for col in todas_cols
            ]
            total_filas = len(lista_dicts_limpia)
            df_limpio = None

        # Obtener columnas reales y nulabilidad de la tabla destino (evita 42S22 y permite ON SARGable)
        partes_tabla = self.tabla_destino.split('.')
        esquema = partes_tabla[0] if len(partes_tabla) > 1 else 'dbo'
        tabla = partes_tabla[-1]
        sql_cols = text("""
            SELECT COLUMN_NAME, IS_NULLABLE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = :esquema AND TABLE_NAME = :tabla
        """)
        rows_cols = conexion.execute(sql_cols, {"esquema": esquema, "tabla": tabla}).fetchall()
        columnas_reales = {row[0] for row in rows_cols}
        columnas_nullables = {
            row[0] for row in rows_cols
            if len(row) > 1 and str(row[1]).upper() == 'YES'
        }

        # 5. Detectar duplicados (Filtrando columnas que existen en el destino para evitar error 42S22)
        columnas_fisicas_key = [c for c in self.columnas_clave_unica if c in todas_cols and c != 'id_origen_rastreo' and c in columnas_reales]
        if not columnas_fisicas_key:
            raise ValueError(
                f"[{self.tabla_destino}] columnas_clave_unica no tiene interseccion con las columnas de la tabla real. "
                f"Clave definida: {self.columnas_clave_unica} | Columnas reales: {columnas_reales}"
            )

        # Predicado ON 100% SARGable: '=' en columnas NOT NULL e 'IS NOT DISTINCT FROM' en nullables
        # (permite Index Seek sobre UX_* en SQL Server 2022/2025 en vez de Table Scan O(N^2)).
        def _construir_on_sargable(alias_izq: str) -> str:
            partes = []
            for c in columnas_fisicas_key:
                if c in columnas_nullables:
                    partes.append(f"{alias_izq}.[{c}] IS NOT DISTINCT FROM dest.[{c}]")
                else:
                    partes.append(f"{alias_izq}.[{c}] = dest.[{c}]")
            return " AND ".join(partes)

        clausula_on_tmp = _construir_on_sargable("tmp")
        clausula_on_src = _construir_on_sargable("src")

        # Columnas físicas para INSERT/UPDATE (excluir auxiliares internas, de rastreo y las que no existen en la base de datos real)
        columnas_dest = [c for c in todas_cols if c != 'id_origen_rastreo' and not c.endswith('_Virtual') and not c.startswith('_') and c in columnas_reales]

        tiebreaker = getattr(self, 'columna_tiebreaker_timestamp', None)

        # Fast-path: si la tabla destino está vacía (reproceso atómico o primera carga) y
        # ya deduplicamos intra-batch, insertar directo con TABLOCK sin MERGE ni NOT EXISTS.
        try:
            destino_vacio = (
                conexion.execute(text(f"SELECT TOP (1) 1 FROM {self.tabla_destino}")).fetchone()
                is None
            )
        except Exception:
            destino_vacio = False

        chunk_size = int(getattr(self, 'chunk_size_insercion', 100000))
        modo_txt = "INSERT directo (TABLOCK, destino vacío)" if destino_vacio else (
            "MERGE SARGable" if (tiebreaker and tiebreaker in todas_cols) else "INSERT NOT EXISTS SARGable"
        )
        _log.info(
            f"DEBUG: Preparando inserción en chunks de {chunk_size} ({modo_txt}). Cols destino: {len(columnas_dest)}"
        )

        # Crear #Temp UNA sola vez fuera del loop y reutilizar con TRUNCATE TABLE por chunk
        from utils.sql_lotes import insertar_en_temp_existente
        cols_ddl = ', '.join(f'[{col}] {tipo}' for col, tipo in cols_con_tipos)
        conexion.execute(text(f"IF OBJECT_ID('tempdb..{nombre_temp}') IS NOT NULL DROP TABLE {nombre_temp}"))
        conexion.execute(text(f"CREATE TABLE {nombre_temp} ({cols_ddl})"))

        col_insert_list = ", ".join([f"[{c}]" for c in columnas_dest])
        col_select_src = ", ".join([f"src.[{c}]" for c in columnas_dest])
        col_select_tmp = ", ".join([f"tmp.[{c}]" for c in columnas_dest])

        try:
            for chunk_idx in range(0, total_filas, chunk_size):
                if es_df:
                    df_chunk = df_limpio.iloc[chunk_idx:chunk_idx + chunk_size]
                    n_chunk = len(df_chunk)
                    if n_chunk == 0:
                        continue
                    datos_chunk = list(zip(*(self._serie_a_lista_python(df_chunk[c]) for c in todas_cols)))
                else:
                    chunk_batch = lista_dicts_limpia[chunk_idx:chunk_idx + chunk_size]
                    n_chunk = len(chunk_batch)
                    if n_chunk == 0:
                        continue
                    datos_chunk = [tuple(row.get(c) for c in todas_cols) for row in chunk_batch]

                num_chunk = chunk_idx // chunk_size + 1
                _log.info(f"DEBUG: Ejecutando chunk {num_chunk}...")
                if chunk_idx > 0:
                    conexion.execute(text(f"TRUNCATE TABLE {nombre_temp}"))

                insertar_en_temp_existente(conexion, nombre_temp, cols_con_tipos, datos_chunk)

                if destino_vacio:
                    sql_bulk = text(f"""
                        INSERT INTO {self.tabla_destino} WITH (TABLOCK) ({col_insert_list})
                        SELECT {col_select_tmp}
                        FROM {nombre_temp} tmp
                    """)
                    res_bulk = conexion.execute(sql_bulk)
                    self.resumen['insertados'] += max(0, res_bulk.rowcount if res_bulk.rowcount and res_bulk.rowcount > 0 else n_chunk)
                elif tiebreaker and tiebreaker in todas_cols:
                    # 6-TB. MERGE SARGable "último timestamp gana" con conteo agregado en SQL (máx 2 filas por red)
                    col_update = ", ".join(
                        [f"dest.[{c}] = src.[{c}]" for c in columnas_dest if c not in columnas_fisicas_key]
                    )
                    sql_merge = text(f"""
                        DECLARE @acciones TABLE (accion NVARCHAR(10));
                        MERGE {self.tabla_destino} AS dest
                        USING {nombre_temp} AS src
                        ON ({clausula_on_src})
                        WHEN MATCHED AND ISNULL(src.[{tiebreaker}], '19000101') > ISNULL(dest.[Fecha_Sistema], '19000101')
                            THEN UPDATE SET {col_update}
                        WHEN NOT MATCHED BY TARGET
                            THEN INSERT ({col_insert_list}) VALUES ({col_select_src})
                        OUTPUT $action INTO @acciones (accion)
                        OPTION (RECOMPILE);
                        SELECT accion, COUNT(*) AS total FROM @acciones GROUP BY accion;
                    """)
                    filas_accion = conexion.execute(sql_merge).fetchall()
                    conteo = {str(r[0]): int(r[1]) for r in filas_accion}
                    n_insert = conteo.get('INSERT', 0)
                    n_update = conteo.get('UPDATE', 0)
                    self.resumen['insertados'] += n_insert
                    self.resumen.setdefault('actualizados_por_tiebreaker', 0)
                    self.resumen['actualizados_por_tiebreaker'] += n_update
                    if n_update > 0:
                        _log.info(
                            f"[{self.tabla_destino}] MERGE tiebreaker chunk {num_chunk}: "
                            f"{n_insert} INSERT, {n_update} UPDATE."
                        )
                else:
                    # 5-orig. Detectar duplicados externos y marcarlos
                    sql_duplicados = text(f"""
                        SELECT tmp.[id_origen_rastreo]
                        FROM {nombre_temp} tmp
                        INNER JOIN {self.tabla_destino} dest ON {clausula_on_tmp}
                    """)
                    duplicados = conexion.execute(sql_duplicados).fetchall()
                    ids_duplicados = {int(d[0]) for d in duplicados if d[0] is not None}

                    for id_dup in ids_duplicados:
                        if 'rechazados_ids' not in self.resumen:
                            self.resumen['rechazados_ids'] = []
                        self.resumen['rechazados_ids'].append({
                            'id': id_dup,
                            'es_duplicado_externo': True
                        })
                        if id_dup in self.ids_procesados:
                            self.ids_procesados.remove(id_dup)
                        self.ids_rechazados.append(id_dup)

                    # 6-orig. INSERT solo los nuevos via WHERE NOT EXISTS SARGable
                    sql_insert = text(f"""
                        INSERT INTO {self.tabla_destino} ({col_insert_list})
                        SELECT {col_select_tmp}
                        FROM {nombre_temp} tmp
                        WHERE NOT EXISTS (
                            SELECT 1 FROM {self.tabla_destino} dest
                            WHERE {clausula_on_tmp}
                        )
                        OPTION (RECOMPILE)
                    """)
                    resultado = conexion.execute(sql_insert)
                    self.resumen['insertados'] += resultado.rowcount
        finally:
            # 7. Limpieza única al terminar todos los chunks
            conexion.execute(text(f"IF OBJECT_ID('tempdb..{nombre_temp}') IS NOT NULL DROP TABLE {nombre_temp}"))

    def _vectorized_get_raw_val(self, df: pd.DataFrame, v_raw_df: pd.DataFrame, col: str) -> pd.Series:
        """
        Versión vectorizada de get_raw_val. Busca el valor en la columna exacta de 'df',
        o en su defecto en la columna de 'v_raw_df' (de forma exacta o case-insensitive).
        Retorna una Series indexada igual que df.
        """
        # 1. Intento exacto en df
        if col in df.columns:
            s = df[col]
            valid_mask = s.notna() & (s.astype(str).str.strip() != '') & (s.astype(str) != 'None') & (s.astype(str) != 'nan')
            if valid_mask.any():
                return s.where(valid_mask, None)
        
        # 2. Intento exacto en v_raw_df
        if not v_raw_df.empty and col in v_raw_df.columns:
            s2 = v_raw_df[col]
            valid_mask2 = s2.notna() & (s2.astype(str).str.strip() != '') & (s2.astype(str) != 'None') & (s2.astype(str) != 'nan')
            if valid_mask2.any():
                return s2.where(valid_mask2, None)
                
        # 3. Búsqueda insensible a mayúsculas/minúsculas en v_raw_df
        if not v_raw_df.empty:
            col_lower = col.lower()
            for c in v_raw_df.columns:
                if c.lower() == col_lower:
                    s3 = v_raw_df[c]
                    valid_mask3 = s3.notna() & (s3.astype(str).str.strip() != '') & (s3.astype(str) != 'None') & (s3.astype(str) != 'nan')
                    if valid_mask3.any():
                        return s3.where(valid_mask3, None)
                        
        return pd.Series([None] * len(df), index=df.index)

    def _get_val_loc(self, row: pd.Series, v_raw: pd.Series, col: str) -> Any:
        """
        Obtiene un valor local para formateo final, revisando en row o en v_raw (incluso case-insensitive).
        """
        if col in row.index:
            val = row[col]
            if val is not None and str(val).strip() not in ('', 'None', 'nan'):
                return val
        if col in v_raw.index:
            val = v_raw[col]
            if val is not None and str(val).strip() not in ('', 'None', 'nan'):
                return val
        col_lower = col.lower()
        for idx in v_raw.index:
            if idx.lower() == col_lower:
                val = v_raw[idx]
                if val is not None and str(val).strip() not in ('', 'None', 'nan'):
                    return val
        return None

    def resolver_dimensiones_batch(
        self,
        df: pd.DataFrame,
        col_fecha: str,
        col_modulo: str,
        col_variedad: str | None = None,
        col_dni: str | None = None,
        col_fundo: str | None = None,
        col_turno: str | None = None,
        col_valvula: str | None = None,
        col_cama: str | None = None,
        col_sector: str | None = None,
        dominio_fecha: str = 'comun',
    ) -> pd.DataFrame:
        """
        Resuelve y valida de manera vectorizada y en batch todas las dimensiones clave
        (Fecha, Variedad, Personal, Geografía).
        Agrupa los lookups por valores únicos para lograr velocidad de C y reducir
        accesos a diccionarios en un factor de 100x a 1000x.
        Filtra y registra en Cuarentena en lote las filas rechazadas.
        """
        if df.empty:
            return df

        df_valid = df.copy()
        
        # Identificar columna ID original
        col_id_origen = self.columna_id
        if col_id_origen not in df_valid.columns:
            col_id_origen = 'ID_Registro_Origen'

        # --- 1. RESOLVER FECHA ---
        raw_fechas = df_valid[col_fecha].dropna().unique()
        mapeo_fechas = {}
        for raw_f in raw_fechas:
            from utils.fechas import procesar_fecha, obtener_id_tiempo
            fecha, valida = procesar_fecha(raw_f, dominio=dominio_fecha)
            if not valida:
                # Reclamar todos los ids origen con esta fecha inválida
                filas_invalidas = df_valid[df_valid[col_fecha] == raw_f]
                for _, r in filas_invalidas.iterrows():
                    id_orig = int(r[col_id_origen])
                    self.registrar_rechazo(
                        id_orig,
                        columna=col_fecha,
                        valor=raw_f,
                        motivo='Fecha invalida o fuera de campana',
                    )
                mapeo_fechas[raw_f] = (None, None)
            else:
                id_tiempo = obtener_id_tiempo(fecha)
                mapeo_fechas[raw_f] = (fecha, id_tiempo)
                
        df_valid['Fecha_Evento_dt'] = df_valid[col_fecha].map(lambda x: mapeo_fechas.get(x, (None, None))[0])
        df_valid['ID_Tiempo'] = df_valid[col_fecha].map(lambda x: mapeo_fechas.get(x, (None, None))[1])
        df_valid = df_valid[df_valid['ID_Tiempo'].notna()]

        if df_valid.empty:
            return df_valid

        # --- 2. RESOLVER VARIEDAD ---
        if col_variedad:
            col_var_lookup = 'Variedad_Canonica' if 'Variedad_Canonica' in df_valid.columns else col_variedad
            raw_vars = df_valid[col_var_lookup].dropna().unique()
            mapeo_vars = {}
            for rv in raw_vars:
                from mdm.lookup import obtener_id_variedad
                id_var = obtener_id_variedad(rv, self.engine)
                if not id_var:
                    filas_invalidas = df_valid[df_valid[col_var_lookup] == rv]
                    for _, r in filas_invalidas.iterrows():
                        id_orig = int(r[col_id_origen])
                        raw_val_orig = r.get(col_variedad) if col_variedad else rv
                        self.registrar_rechazo(
                            id_orig,
                            columna='Variedad_Raw',
                            valor=raw_val_orig,
                            motivo='Variedad sin match en Dim_Variedad',
                            tipo_regla='MDM',
                        )
                    mapeo_vars[rv] = None
                else:
                    mapeo_vars[rv] = id_var
            df_valid['ID_Variedad'] = df_valid[col_var_lookup].map(lambda x: mapeo_vars.get(x))
            df_valid = df_valid[df_valid['ID_Variedad'].notna()]

        if df_valid.empty:
            return df_valid

        # --- 3. RESOLVER PERSONAL ---
        if col_dni:
            raw_dnis = df_valid[col_dni].dropna().unique()
            mapeo_dnis = {}
            for rd in raw_dnis:
                from utils.dni import procesar_dni
                from mdm.lookup import obtener_id_personal
                dni, _ = procesar_dni(rd)
                id_pers = obtener_id_personal(dni, self.engine)
                mapeo_dnis[rd] = id_pers
            df_valid['ID_Personal'] = df_valid[col_dni].map(lambda x: mapeo_dnis.get(x, -1))
        else:
            df_valid['ID_Personal'] = -1

        # --- 4. RESOLVER GEOGRAFIA ---
        fundo_series = df_valid[col_fundo] if col_fundo and col_fundo in df_valid.columns else pd.Series([None] * len(df_valid), index=df_valid.index)
        sector_series = df_valid[col_sector] if col_sector and col_sector in df_valid.columns else pd.Series([None] * len(df_valid), index=df_valid.index)
        modulo_series = df_valid[col_modulo]
        turno_series = df_valid[col_turno] if col_turno and col_turno in df_valid.columns else pd.Series([None] * len(df_valid), index=df_valid.index)
        valvula_series = df_valid[col_valvula] if col_valvula and col_valvula in df_valid.columns else pd.Series([None] * len(df_valid), index=df_valid.index)
        cama_series = df_valid[col_cama] if col_cama and col_cama in df_valid.columns else pd.Series([None] * len(df_valid), index=df_valid.index)

        df_geo_keys = pd.DataFrame({
            'fundo': fundo_series,
            'sector': sector_series,
            'modulo': modulo_series,
            'turno': turno_series,
            'valvula': valvula_series,
            'cama': cama_series
        }, index=df_valid.index)

        from mdm.lookup import _geo_token, _geo_nombre_token, FUNDO_DEFECTO
        df_geo_keys['f_tok'] = df_geo_keys['fundo'].map(lambda x: _geo_nombre_token(x) or FUNDO_DEFECTO)
        df_geo_keys['s_tok'] = df_geo_keys['sector'].map(_geo_nombre_token)
        df_geo_keys['m_tok'] = df_geo_keys['modulo'].map(_geo_token)
        df_geo_keys['t_tok'] = df_geo_keys['turno'].map(_geo_token)
        df_geo_keys['v_tok'] = df_geo_keys['valvula'].map(_geo_token)
        df_geo_keys['c_tok'] = df_geo_keys['cama'].map(_geo_token)

        df_geo_keys['clave_geo'] = list(zip(
            df_geo_keys['f_tok'],
            df_geo_keys['s_tok'],
            df_geo_keys['m_tok'],
            df_geo_keys['t_tok'],
            df_geo_keys['v_tok'],
            df_geo_keys['c_tok']
        ))

        unique_geos = df_geo_keys['clave_geo'].unique()
        mapeo_geos = {}
        for gkey in unique_geos:
            f, s, m, t, v, c = gkey
            mapeo_geos[gkey] = self._resolver_geografia_base(f, s, m, turno=t, valvula=v, cama=c)

        df_valid['_res_geo_dict'] = df_geo_keys['clave_geo'].map(mapeo_geos)
        geo_valid_mask = df_valid['_res_geo_dict'].map(lambda d: d is not None and d.get('id_geografia') is not None)

        df_invalid_geo = df_valid[~geo_valid_mask]
        if not df_invalid_geo.empty:
            from silver.facts._helpers_fact_comunes import motivo_cuarentena_geografia
            for idx, r in df_invalid_geo.iterrows():
                id_orig = int(r[col_id_origen])
                res_dict = r['_res_geo_dict'] or {}
                fundo_val = r.get(col_fundo) if col_fundo else None
                modulo_val = r.get(col_modulo)
                turno_val = r.get(col_turno) if col_turno else None
                valvula_val = r.get(col_valvula) if col_valvula else None
                self.registrar_rechazo(
                    id_orig,
                    columna=col_modulo,
                    valor=f"Fundo={fundo_val} | Modulo={modulo_val} | Turno={turno_val} | Valvula={valvula_val}",
                    motivo=motivo_cuarentena_geografia(res_dict),
                    tipo_regla='MDM',
                )

        df_valid = df_valid[geo_valid_mask]
        df_valid['ID_Geografia'] = df_valid['_res_geo_dict'].map(lambda d: d['id_geografia'])
        df_valid['_id_modulo_catalogo'] = df_valid['_res_geo_dict'].map(lambda d: d.get('id_modulo_catalogo'))
        
        # Eliminar columnas temporales
        df_valid = df_valid.drop(columns=['_res_geo_dict'])
        return df_valid

    # ── finalizacion ───────────────────────────────────────────────────────────

    def finalizar_proceso(self, contexto: ContextoTransaccionalETL) -> dict:
        """Marca estados de carga, reporta cuarentena y evalua el Circuit Breaker."""
        
        if self.ids_procesados:
            contexto.marcar_estado_carga(self.tabla_origen, self.columna_id, self.ids_procesados)
        if self.ids_rechazados:
            contexto.marcar_estado_carga(self.tabla_origen, self.columna_id, self.ids_rechazados, estado='RECHAZADO')
        if self.resumen.get('cuarentena'):
            contexto.enviar_cuarentena(self.tabla_origen, self.resumen['cuarentena'])

        # ── Resumen de Continuidad ─────────────────────────────────────────────
        
        # 3. Calcular rechazo real (ignoring already existing technical duplicates)
        # Solo contamos como rechazo de CALIDAD lo que no es un duplicado externo
        lista_rechazos = self.resumen.get('rechazados_ids', [])
        rechazos_reales = [
            r for r in lista_rechazos
            if not r.get('es_duplicado_externo', False)
            and not r.get('es_duplicado_interno', False)
        ]
        unique_ids_rechazados = len(set(r['id'] for r in rechazos_reales))
        
        total_leidos = self.resumen.get('leidos', 0)
        breaker = circuit_breaker.evaluar(
            total_leidos, unique_ids_rechazados,
            umbrales=circuit_breaker.UmbralesCircuitBreaker(
                warning=self.LIMITE_WARNING, error=self.LIMITE_ERROR, critico=self.LIMITE_CRITICO,
            ),
            tabla=self.tabla_destino,
        )
        porcentaje_rechazo = breaker.porcentaje_rechazo
        
        # 4. Reporte final
        insertados_total = self.resumen.get('insertados', 0)
        _log.info(f"-> {total_leidos} leidos | {insertados_total} insertados | {unique_ids_rechazados} rechazados reales | {int(porcentaje_rechazo)}% rechazo real")

        # ── Deteccion de PERDIDA SILENCIOSA / desync (Bug #5) ─────────────────
        # Se leyo volumen significativo de Bronce pero nada se inserto NI se
        # rechazo: firma inequivoca de clave de grano degenerada, desfase de
        # esquema enmascarado, o estado de carga mal marcado. Antes esto pasaba
        # inadvertido (caso Tasa_Crecimiento: 418K leidos -> 0 Silver). Se emite
        # ERROR visible y se expone una bandera para el orquestador/auditoria.
        posible_perdida_silenciosa = (
            total_leidos >= 50 and insertados_total == 0 and unique_ids_rechazados == 0
        )
        if posible_perdida_silenciosa:
            _log.error(
                f"[POSIBLE PERDIDA SILENCIOSA] {self.tabla_destino}: {total_leidos} leidos, "
                f"0 insertados y 0 rechazados. Revisar clave de grano / layout Bronce / Estado_Carga."
            )

        # Evaluar nunca hace commit, rollback ni lanza por severidad. El flujo
        # incremental decide después del commit; el reproceso atómico decide
        # antes del commit externo para conservar la fact anterior al fallar.
        if breaker.nivel:
            _log.log(
                logging.WARNING if breaker.nivel == 'WARNING' else logging.ERROR,
                "[CIRCUIT BREAKER %s] %s", breaker.nivel, breaker.mensaje,
            )

        return {
            'Tabla_Destino': self.tabla_destino,
            'Filas_Leidas_Bronce': total_leidos,
            'Filas_Insertadas': self.resumen.get('insertados', 0),
            'Nuevos_Casos_Cuarentena': unique_ids_rechazados,
            'cuarentena': self.resumen.get('cuarentena', []),
            'Bloqueo_Integridad': breaker.nivel == "WARNING",  # Contrato legado, conservar compatibilidad
            'Dependencias_Incumplidas': [],
            'resueltos_por_tiebreaker': self.resumen.get('resueltos_por_tiebreaker', 0),
            'posible_perdida_silenciosa': posible_perdida_silenciosa,
            # El llamador aplica el dictamen a su límite transaccional.
            'breaker_nivel': breaker.nivel,
            'breaker_mensaje': breaker.mensaje if breaker.nivel else None,
            'breaker_porcentaje': porcentaje_rechazo,
            'breaker_total_leidos': total_leidos,
            'breaker_rechazados': unique_ids_rechazados,
        }
