"""
fact_conteo_fenologico.py
=========================
Carga Silver.Fact_Conteo_Fenologico desde Bronce.Conteo_Fruta.

Soporta dos layouts de origen:
1) Layout largo: Estado_Raw + Cantidad_Organos_Raw poblados.
2) Layout ancho: valores en Valores_Raw (Botones/Flores/Fases/etc.) y Punto_Raw.
"""

import re
import unicodedata
import pandas as pd
from sqlalchemy.engine import Engine
from sqlalchemy import text

from utils.contexto_transaccional import ContextoTransaccionalETL
from utils.fechas import obtener_id_tiempo, parsear_fecha, parsear_serie_fechas
from mdm.lookup import obtener_id_estado_fenologico
from mdm.homologador import homologar_columna
from silver.facts._base_processor import BaseFactProcessor
from silver.facts._helpers_fact_comunes import (
    finalizar_resumen_fact as _finalizar_resumen_fact,
    parsear_valores_raw as _parsear_valores_raw,
)


TABLA_ORIGEN = 'Bronce.Conteo_Fruta'
TABLA_DESTINO = 'Silver.Fact_Conteo_Fenologico'

MAPA_ESTADOS_WIDE = {
    'Botones_Florales_Raw': 'Boton Floral',
    'Flores_Raw': 'Flor',
    'Bayas_Pequenas_Raw': 'Pequena',
    'Bayas_Grandes_Verdes_Raw': 'Verde',
    'Fase1_Raw': 'Inicio F1',
    'Fase2_Raw': 'Inicio F2',
    'Bayas_Cremas_Raw': 'Crema',
    'Bayas_Maduras_Raw': 'Madura',
    'Bayas_Cosechables_Raw': 'Cosechable',
}

SQL_INSERT_FACT = text("""
    INSERT INTO Silver.Fact_Conteo_Fenologico (
        ID_Geografia, ID_Tiempo, ID_Variedad,
        ID_Personal, ID_Estado_Fenologico,
        Cantidad_Organos, Plantas_Productivas, Plantas_No_Productivas,
        Fecha_Evento, Fecha_Sistema, Estado_DQ
    ) VALUES (
        :id_geo, :id_tiempo, :id_variedad,
        :id_personal, :id_estado,
        :cantidad, :plantas_prod, :plantas_noprod,
        :fecha_evento, SYSDATETIME(), 'OK'
    )
""")


def _normalizar_tipo_evaluacion(valor) -> str:
    texto = str(valor or '').strip()
    if not texto:
        return ''
    texto = unicodedata.normalize('NFKD', texto)
    texto = ''.join(ch for ch in texto if not unicodedata.combining(ch))
    texto = texto.casefold()
    texto = re.sub(r'[^a-z0-9]+', ' ', texto)
    return re.sub(r'\s+', ' ', texto).strip()


def _es_evaluacion_compatible_con_conteo(valor) -> bool:
    """
    Acepta filas del layout real de conteo de flores, incluyendo variantes
    operativas observadas en el Excel de campo.

    Casos validados:
    - CONTEO DE FLORES
    - ENSAYO DE CONTEO
    - PODA GENERAL

    Si la fuente no trae evaluacion, conserva compatibilidad hacia atras.
    """
    normalizado = _normalizar_tipo_evaluacion(valor)
    if not normalizado:
        return True
    if 'conteo' in normalizado or 'fenolog' in normalizado:
        return True
    if normalizado == 'poda general':
        return True
    return False


def _normalizar_cantidad(valor) -> int:
    try:
        return int(float(str(valor)))
    except (ValueError, TypeError):
        return 0


def _a_entero_nulo(valor) -> int | None:
    try:
        if valor is None or str(valor).strip() in ('', 'None', 'nan', 'NULL'):
            return None
        return int(float(str(valor)))
    except (ValueError, TypeError):
        return None


def _extraer_estados_desde_fila(fila) -> list[tuple[str, int]]:
    estado_raw = fila.get('Estado_Raw')
    cantidad_raw = fila.get('Cantidad_Organos_Raw')

    if estado_raw is not None and str(estado_raw).strip() and cantidad_raw is not None and str(cantidad_raw).strip():
        return [(str(estado_raw).strip(), _normalizar_cantidad(cantidad_raw))]

    valores = _parsear_valores_raw(fila.get('Valores_Raw'))
    estados: list[tuple[str, int]] = []
    
    # Mapeo unificado para soportar tanto columnas físicas del nuevo layout como las llaves de Valores_Raw antiguas
    mapeo_dual = {
        'Boton Floral': ['BotonesFlorales_Raw', 'Botones_Florales_Raw'],
        'Flor': ['Flores_Raw', 'Flores_Raw'],
        'Pequena': ['BayasPequenas_Raw', 'Bayas_Pequenas_Raw'],
        'Verde': ['BayasGrandes_Raw', 'Bayas_Grandes_Verdes_Raw'],
        'Inicio F1': ['Fase1_Raw', 'Fase1_Raw'],
        'Inicio F2': ['Fase2_Raw', 'Fase2_Raw'],
        'Crema': ['BayasCremas_Raw', 'Bayas_Cremas_Raw'],
        'Madura': ['BayasMaduras_Raw', 'Bayas_Maduras_Raw'],
        'Cosechable': ['BayasCosechables_Raw', 'Bayas_Cosechables_Raw'],
        'Yema Hinchada': ['YemasActivadas_Raw', 'Yemas_Activadas_Raw', 'YemasHinchadas_Raw', 'Yemas_Hinchadas_Raw', 'Yema_Hinchada_Raw'],
    }

    for nombre_estado, claves in mapeo_dual.items():
        cantidad_val = None
        for c in claves:
            v = fila.get(c) if c in fila else None
            if pd.notna(v) and str(v).strip() != '':
                cantidad_val = v
                break

        if cantidad_val is None:
            for c in claves:
                v = valores.get(c)
                if pd.notna(v) and str(v).strip() != '':
                    cantidad_val = v
                    break

        if cantidad_val is not None:
            cantidad = _normalizar_cantidad(cantidad_val)
            estados.append((nombre_estado, cantidad))
            
    return estados


MAPEO_DUAL_ESTADOS: dict[str, list[str]] = {
    'Boton Floral': ['BotonesFlorales_Raw', 'Botones_Florales_Raw'],
    'Flor': ['Flores_Raw'],
    'Pequena': ['BayasPequenas_Raw', 'Bayas_Pequenas_Raw'],
    'Verde': ['BayasGrandes_Raw', 'Bayas_Grandes_Verdes_Raw'],
    'Inicio F1': ['Fase1_Raw'],
    'Inicio F2': ['Fase2_Raw'],
    'Crema': ['BayasCremas_Raw', 'Bayas_Cremas_Raw'],
    'Madura': ['BayasMaduras_Raw', 'Bayas_Maduras_Raw'],
    'Cosechable': ['BayasCosechables_Raw', 'Bayas_Cosechables_Raw'],
    'Yema Hinchada': [
        'YemasActivadas_Raw',
        'Yemas_Activadas_Raw',
        'YemasHinchadas_Raw',
        'Yemas_Hinchadas_Raw',
        'Yema_Hinchada_Raw',
    ],
}


def _extraer_de_valores_raw_vectorizado(
    serie_valores: pd.Series,
    mask_faltantes: pd.Series,
    claves: list[str],
) -> pd.Series:
    """Extrae el primer valor no vacío de `claves` desde `Valores_Raw` solo en filas faltantes."""
    resultado = pd.Series(pd.NA, index=serie_valores.index, dtype='string')
    if not mask_faltantes.any() or not claves:
        return resultado

    sub = serie_valores.loc[mask_faltantes]
    sub_no_nulo = sub.dropna()
    if sub_no_nulo.empty:
        return resultado

    pendiente = pd.Series(True, index=sub_no_nulo.index)
    for clave in claves:
        if not pendiente.any():
            break
        patron = rf'(?:^|\|\s*){re.escape(clave)}\s*=\s*([^|]*)'
        extraido = sub_no_nulo.loc[pendiente].str.extract(patron, expand=False)
        extraido = extraido.str.strip()
        valido = extraido.notna() & (~extraido.str.lower().isin(['', 'none', 'nan', 'null']))
        if valido.any():
            idx_val = extraido.index[valido]
            resultado.loc[idx_val] = extraido.loc[idx_val]
            pendiente.loc[idx_val] = False

    return resultado


class ProcesadorConteoFenologico(BaseFactProcessor):
    def __init__(self, engine: Engine):
        super().__init__(engine, TABLA_ORIGEN, TABLA_DESTINO, columna_id='ID_Conteo_Fruta')
        self.columnas_clave_unica = ['ID_Geografia', 'ID_Tiempo', 'ID_Variedad', 'ID_Estado_Fenologico', 'Punto']
        self.columna_tiebreaker_timestamp = 'Fecha_Registro'

    def _construir_payload(self, df: pd.DataFrame) -> pd.DataFrame:
        # Pre-vectorización: castea columnas numéricas a float (NaN-aware),
        # evitando que 'nan' literal contamine los inserts a temp tables.
        cols_num = ('Punto_Raw', 'PlantasProductivas_Raw', 'PlantasNoProductivas_Raw',
                    'Cantidad_Organos_Raw', 'BotonesFlorales_Raw', 'Flores_Raw',
                    'BayasPequenas_Raw', 'BayasGrandes_Raw', 'Fase1_Raw', 'Fase2_Raw',
                    'BayasCremas_Raw', 'BayasMaduras_Raw', 'BayasCosechables_Raw',
                    'YemasActivadas_Raw', 'Muestras_Raw')
        for c in cols_num:
            if c in df.columns:
                df[c] = pd.to_numeric(df[c], errors='coerce')

        # 1. Filtrar evaluaciones compatibles vectorialmente
        mask_compat = df['Tipo_Evaluacion_Raw'].map(_es_evaluacion_compatible_con_conteo)
        df_incompat = df[~mask_compat]
        if not df_incompat.empty:
            for id_orig, tipo_eval in zip(
                df_incompat['ID_Conteo_Fruta'].tolist(),
                df_incompat['Tipo_Evaluacion_Raw'].tolist(),
            ):
                self.registrar_rechazo(
                    int(id_orig),
                    'Tipo_Evaluacion_Raw',
                    tipo_eval,
                    'Evaluacion no compatible con Fact_Conteo_Fenologico',
                )

        df_compat = df[mask_compat]
        if df_compat.empty:
            return pd.DataFrame()

        # 2. Resolver dimensiones en batch
        df_resolved = self.resolver_dimensiones_batch(
            df_compat,
            col_fecha='Fecha_Raw',
            col_modulo='Modulo_Raw',
            col_variedad='Variedad_Canonica',
            col_fundo='Fundo_Raw',
            col_turno='Turno_Raw',
            col_valvula='Valvula_Raw',
            col_dni='Evaluador_Raw',
            col_sector='Sector_Raw',
            dominio_fecha='conteo_fenologico'
        )

        if df_resolved.empty:
            return pd.DataFrame()

        df_resolved = df_resolved.reset_index(drop=True)
        serie_valores_raw = (
            df_resolved['Valores_Raw'].astype('string')
            if 'Valores_Raw' in df_resolved.columns
            else pd.Series(pd.NA, index=df_resolved.index, dtype='string')
        )

        # 3. Extraer Plantas_Productivas, Plantas_No_Productivas, Punto y Fecha_Registro vectorialmente
        def _extraer_entero_nulo(col_fisica: str, claves_fallback: list[str]) -> pd.Series:
            serie = (
                pd.to_numeric(df_resolved[col_fisica], errors='coerce')
                if col_fisica in df_resolved.columns
                else pd.Series(float('nan'), index=df_resolved.index, dtype='float64')
            )
            faltantes = serie.isna()
            if faltantes.any():
                fb = _extraer_de_valores_raw_vectorizado(serie_valores_raw, faltantes, claves_fallback)
                fb_num = pd.to_numeric(fb, errors='coerce')
                serie = serie.where(~faltantes, fb_num)
            return serie.round(0).astype('Int64')

        plantas_prod = _extraer_entero_nulo(
            'PlantasProductivas_Raw',
            ['PlantasProductivas_Raw', 'Plantas_Productivas', 'PlantasProductivas'],
        )
        plantas_noprod = _extraer_entero_nulo(
            'PlantasNoProductivas_Raw',
            ['PlantasNoProductivas_Raw', 'Plantas_No_Productivas', 'PlantasNoProductivas'],
        )
        punto = _extraer_entero_nulo('Punto_Raw', ['Punto_Raw', 'Punto']).fillna(0).astype('int64')
        fecha_registro = (
            parsear_serie_fechas(df_resolved['Fecha_Registro_Raw'])
            if 'Fecha_Registro_Raw' in df_resolved.columns
            else pd.Series(pd.NaT, index=df_resolved.index, dtype='datetime64[ns]')
        )

        base_df = pd.DataFrame({
            'ID_Geografia': df_resolved['ID_Geografia'],
            '_id_modulo_catalogo': df_resolved['_id_modulo_catalogo'],
            'ID_Tiempo': df_resolved['ID_Tiempo'].astype('int64'),
            'ID_Variedad': df_resolved['ID_Variedad'].astype('int64'),
            'ID_Personal': df_resolved['ID_Personal'].astype('int64'),
            'Plantas_Productivas': plantas_prod,
            'Plantas_No_Productivas': plantas_noprod,
            'Punto': punto,
            'Fecha_Evento': df_resolved['Fecha_Evento_dt'],
            'Fecha_Registro': fecha_registro,
            'id_origen_rastreo': df_resolved['ID_Conteo_Fruta'].astype('int64'),
        }, index=df_resolved.index)

        # 4. Separar layout largo vs layout ancho y expandir con pd.melt()
        tiene_estado = (
            df_resolved['Estado_Raw'].notna()
            & (df_resolved['Estado_Raw'].astype('string').str.strip() != '')
            if 'Estado_Raw' in df_resolved.columns
            else pd.Series(False, index=df_resolved.index)
        )
        tiene_cant_largo = (
            df_resolved['Cantidad_Organos_Raw'].notna()
            if 'Cantidad_Organos_Raw' in df_resolved.columns
            else pd.Series(False, index=df_resolved.index)
        )
        mask_largo = tiene_estado & tiene_cant_largo

        partes_expandidas: list[pd.DataFrame] = []

        if mask_largo.any():
            df_largo = base_df.loc[mask_largo].copy()
            df_largo['_estado_raw'] = df_resolved.loc[mask_largo, 'Estado_Raw'].astype('string').str.strip()
            df_largo['Cantidad_Organos'] = (
                pd.to_numeric(df_resolved.loc[mask_largo, 'Cantidad_Organos_Raw'], errors='coerce')
                .fillna(0)
                .astype('int64')
            )
            partes_expandidas.append(df_largo)

        mask_ancho = ~mask_largo
        if mask_ancho.any():
            df_ancho_src = df_resolved.loc[mask_ancho]
            sv_ancho = serie_valores_raw.loc[mask_ancho]
            ancho_estados: dict[str, pd.Series] = {}

            for nombre_estado, claves in MAPEO_DUAL_ESTADOS.items():
                serie_val = pd.Series(float('nan'), index=df_ancho_src.index, dtype='float64')
                for col_fisica in claves:
                    if col_fisica in df_ancho_src.columns:
                        cand = pd.to_numeric(df_ancho_src[col_fisica], errors='coerce')
                        serie_val = serie_val.where(serie_val.notna(), cand)

                faltantes = serie_val.isna()
                if faltantes.any():
                    fb = _extraer_de_valores_raw_vectorizado(sv_ancho, faltantes, claves)
                    presente_fb = fb.notna()
                    if presente_fb.any():
                        fb_num = pd.to_numeric(fb.loc[presente_fb], errors='coerce').fillna(0.0)
                        serie_val.loc[presente_fb] = fb_num

                ancho_estados[nombre_estado] = serie_val

            df_ancho_con_estados = pd.concat(
                [base_df.loc[mask_ancho], pd.DataFrame(ancho_estados, index=df_ancho_src.index)],
                axis=1,
            )
            cols_base = list(base_df.columns)
            cols_estados = list(MAPEO_DUAL_ESTADOS.keys())
            df_melted = pd.melt(
                df_ancho_con_estados,
                id_vars=cols_base,
                value_vars=cols_estados,
                var_name='_estado_raw',
                value_name='Cantidad_Organos',
            )
            df_melted = df_melted[df_melted['Cantidad_Organos'].notna()].copy()
            if not df_melted.empty:
                df_melted['Cantidad_Organos'] = df_melted['Cantidad_Organos'].astype('int64')
                partes_expandidas.append(df_melted)

        if not partes_expandidas:
            for id_orig, val_raw in zip(
                df_resolved['ID_Conteo_Fruta'].tolist(),
                serie_valores_raw.tolist(),
            ):
                self.registrar_rechazo(
                    int(id_orig),
                    'Valores_Raw',
                    None if pd.isna(val_raw) else str(val_raw),
                    'No se encontraron estados fenologicos/cantidades en fila',
                )
            return pd.DataFrame()

        df_expandido = (
            partes_expandidas[0]
            if len(partes_expandidas) == 1
            else pd.concat(partes_expandidas, ignore_index=True)
        )

        # Registrar rechazos de filas de df_resolved que no generaron ningún estado
        ids_con_estado = set(df_expandido['id_origen_rastreo'].unique().tolist())
        mask_sin_estado = ~df_resolved['ID_Conteo_Fruta'].astype('int64').isin(ids_con_estado)
        if mask_sin_estado.any():
            for id_orig, val_raw in zip(
                df_resolved.loc[mask_sin_estado, 'ID_Conteo_Fruta'].tolist(),
                serie_valores_raw.loc[mask_sin_estado].tolist(),
            ):
                self.registrar_rechazo(
                    int(id_orig),
                    'Valores_Raw',
                    None if pd.isna(val_raw) else str(val_raw),
                    'No se encontraron estados fenologicos/cantidades en fila',
                )

        # 5. Resolver ID_Estado_Fenologico una sola vez por estado único (~10 llamadas)
        estados_unicos = df_expandido['_estado_raw'].dropna().unique().tolist()
        cache_estado = {
            est: obtener_id_estado_fenologico(est, self.engine)
            for est in estados_unicos
        }
        df_expandido['ID_Estado_Fenologico'] = df_expandido['_estado_raw'].map(cache_estado)

        mask_estado_invalido = df_expandido['ID_Estado_Fenologico'].isna()
        if mask_estado_invalido.any():
            for est_raw, id_orig in zip(
                df_expandido.loc[mask_estado_invalido, '_estado_raw'].tolist(),
                df_expandido.loc[mask_estado_invalido, 'id_origen_rastreo'].tolist(),
            ):
                self.resumen['cuarentena'].append({
                    'columna': 'Estado_Raw',
                    'valor': est_raw,
                    'motivo': 'Estado fenologico no reconocido',
                    'severidad': 'ALTO',
                    'id_registro_origen': int(id_orig),
                })

        df_valido = df_expandido[~mask_estado_invalido].copy()
        ids_validos = set(df_valido['id_origen_rastreo'].unique().tolist()) if not df_valido.empty else set()

        # Filas que tenían estados pero ninguno fue reconocido
        ids_perdidos = ids_con_estado - ids_validos
        for id_orig in ids_perdidos:
            self.registrar_rechazo(
                int(id_orig),
                'Estado_Raw',
                None,
                'Ningún estado fenologico reconocido en la fila',
            )

        if df_valido.empty:
            return pd.DataFrame()

        self.ids_procesados.extend(int(i) for i in ids_validos)
        df_valido['ID_Estado_Fenologico'] = df_valido['ID_Estado_Fenologico'].astype('int64')
        df_valido['Estado_DQ'] = 'OK'

        cols_salida = [
            'ID_Geografia',
            '_id_modulo_catalogo',
            'ID_Tiempo',
            'ID_Variedad',
            'ID_Personal',
            'ID_Estado_Fenologico',
            'Cantidad_Organos',
            'Plantas_Productivas',
            'Plantas_No_Productivas',
            'Punto',
            'Fecha_Evento',
            'Fecha_Registro',
            'Estado_DQ',
            'id_origen_rastreo',
        ]
        return df_valido[cols_salida].reset_index(drop=True)


def cargar_fact_conteo_fenologico(engine: Engine) -> dict:
    proc = ProcesadorConteoFenologico(engine)

    cols_raw = [
        'Fecha_Raw', 'Fundo_Raw', 'Sector_Raw', 'Modulo_Raw', 'Turno_Raw',
        'Valvula_Raw', 'Variedad_Raw', 'Evaluador_Raw', 'Color_Cinta_Raw',
        'Estado_Raw', 'Cantidad_Organos_Raw', 'Tipo_Evaluacion_Raw',
        'Valores_Raw', 'Fecha_Registro_Raw',
        'Punto_Raw', 'BotonesFlorales_Raw', 'Flores_Raw', 'BayasPequenas_Raw',
        'BayasGrandes_Raw', 'Fase1_Raw', 'Fase2_Raw', 'BayasCremas_Raw',
        'BayasMaduras_Raw', 'BayasCosechables_Raw', 'YemasActivadas_Raw',
        'PlantasProductivas_Raw', 'PlantasNoProductivas_Raw', 'Muestras_Raw'
    ]
    df = proc.leer_bronce(cols_raw)
    if df.empty:
        return _finalizar_resumen_fact(proc.resumen)
    proc.resumen['leidos'] = len(df)

    with ContextoTransaccionalETL(engine) as contexto:
        conexion = contexto._conexion_activa()

        df, cuarentenas_var = homologar_columna(
            df, 'Variedad_Raw', 'Variedad_Canonica', TABLA_ORIGEN, conexion,
            columna_id_origen='ID_Conteo_Fruta',
        )
        proc.resumen['cuarentena'].extend(cuarentenas_var)

        payload = proc._construir_payload(df)
        proc._ejecutar_insercion_masiva_segura(contexto, payload, '#Temp_ConteoFenologico')

        return proc.finalizar_proceso(contexto)
