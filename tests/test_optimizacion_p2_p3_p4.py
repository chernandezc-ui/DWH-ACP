"""Tests unitarios para las palancas P2 (melt Conteo Fenológico), P3 (DataFrame fast-path) y P4 (TRUNCATE)."""

from __future__ import annotations

import datetime
import sys
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest

RAIZ = Path(__file__).resolve().parents[1]
ETL_DIR = RAIZ / "ETL"
if str(ETL_DIR) not in sys.path:
    sys.path.insert(0, str(ETL_DIR))

from silver.facts import fact_conteo_fenologico as mod_cf  # noqa: E402
from silver.facts._base_processor import BaseFactProcessor  # noqa: E402
import pipeline as mod_pipeline  # noqa: E402


# ── P2: Vectorización de Fact_Conteo_Fenologico ────────────────────────────────

def test_p2_construir_payload_vectorizado_ancho_valores_raw_y_largo(monkeypatch):
    proc = object.__new__(mod_cf.ProcesadorConteoFenologico)
    proc.engine = MagicMock()
    proc.tabla_origen = mod_cf.TABLA_ORIGEN
    proc.tabla_destino = mod_cf.TABLA_DESTINO
    proc.columna_id = "ID_Conteo_Fruta"
    proc.columnas_clave_unica = [
        "ID_Geografia", "ID_Tiempo", "ID_Variedad", "ID_Estado_Fenologico", "Punto"
    ]
    proc.columna_tiebreaker_timestamp = "Fecha_Registro"
    proc.ids_procesados = []
    proc.ids_rechazados = []
    proc.resumen = {
        "leidos": 0,
        "insertados": 0,
        "rechazados": 0,
        "cuarentena": [],
        "rechazados_ids": [],
        "resueltos_por_tiebreaker": 0,
    }

    # Evitar llamadas reales a resolver_dimensiones_batch y obtener_id_estado_fenologico
    def _fake_resolver(df_compat, **kwargs):
        out = df_compat.copy()
        out["ID_Geografia"] = 100
        out["_id_modulo_catalogo"] = 7
        out["ID_Tiempo"] = 20260313
        out["ID_Variedad"] = 3
        out["ID_Personal"] = 99
        out["Fecha_Evento_dt"] = pd.Timestamp("2026-03-13")
        return out

    monkeypatch.setattr(proc, "resolver_dimensiones_batch", _fake_resolver)
    mapa_estados = {"Boton Floral": 1, "Flor": 2, "Yema Hinchada": 10}
    monkeypatch.setattr(mod_cf, "obtener_id_estado_fenologico", lambda est, eng: mapa_estados.get(est))

    df_in = pd.DataFrame([
        # Fila 1: ancho físico (incluye 0 que debe conservarse) + Yemas_Hinchadas_Raw en Valores_Raw
        {
            "ID_Conteo_Fruta": 1,
            "Tipo_Evaluacion_Raw": "CONTEO DE FLORES",
            "BotonesFlorales_Raw": "5",
            "Flores_Raw": "0",
            "YemasActivadas_Raw": None,
            "Estado_Raw": None,
            "Cantidad_Organos_Raw": None,
            "PlantasProductivas_Raw": None,
            "PlantasNoProductivas_Raw": "1",
            "Punto_Raw": None,
            "Valores_Raw": "Yemas_Hinchadas_Raw=18 | Plantas_Productivas=4 | Punto=3",
            "Fecha_Registro_Raw": "2026-03-13 06:41:58",
        },
        # Fila 2: layout largo
        {
            "ID_Conteo_Fruta": 2,
            "Tipo_Evaluacion_Raw": "CONTEO DE FLORES",
            "BotonesFlorales_Raw": None,
            "Flores_Raw": None,
            "YemasActivadas_Raw": None,
            "Estado_Raw": "Flor",
            "Cantidad_Organos_Raw": "7",
            "PlantasProductivas_Raw": "2",
            "PlantasNoProductivas_Raw": "0",
            "Punto_Raw": "5",
            "Valores_Raw": None,
            "Fecha_Registro_Raw": "2026-03-13 07:00:00",
        },
        # Fila 3: evaluación incompatible -> rechazada
        {
            "ID_Conteo_Fruta": 3,
            "Tipo_Evaluacion_Raw": "EVALUACION DE COSECHA",
            "BotonesFlorales_Raw": "10",
            "Flores_Raw": None,
            "YemasActivadas_Raw": None,
            "Estado_Raw": None,
            "Cantidad_Organos_Raw": None,
            "PlantasProductivas_Raw": None,
            "PlantasNoProductivas_Raw": None,
            "Punto_Raw": "1",
            "Valores_Raw": None,
            "Fecha_Registro_Raw": None,
        },
    ])

    res = proc._construir_payload(df_in)

    assert isinstance(res, pd.DataFrame)
    # Fila 1 -> 3 estados (Boton Floral=5, Flor=0, Yema Hinchada=18); Fila 2 -> 1 estado (Flor=7)
    assert len(res) == 4
    assert sorted(proc.ids_procesados) == [1, 2]
    assert 3 in proc.ids_rechazados

    f1 = res[res["id_origen_rastreo"] == 1].set_index("ID_Estado_Fenologico")
    assert f1.loc[1, "Cantidad_Organos"] == 5
    assert f1.loc[2, "Cantidad_Organos"] == 0  # cero conservado
    assert f1.loc[10, "Cantidad_Organos"] == 18
    assert int(f1.loc[1, "Plantas_Productivas"]) == 4  # desde Valores_Raw
    assert int(f1.loc[1, "Plantas_No_Productivas"]) == 1
    assert int(f1.loc[1, "Punto"]) == 3  # desde Valores_Raw

    f2 = res[res["id_origen_rastreo"] == 2].iloc[0]
    assert int(f2["ID_Estado_Fenologico"]) == 2
    assert int(f2["Cantidad_Organos"]) == 7
    assert int(f2["Punto"]) == 5


# ── P3: Fast-path DataFrame en _base_processor.py ─────────────────────────────

class _FakeResult:
    def __init__(self, rows=None, rowcount: int = 0):
        self._rows = list(rows) if rows is not None else []
        self.rowcount = rowcount

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _FakeCursor:
    def __init__(self):
        self.fast_executemany = False
        self.rows_inserted: list[tuple] = []

    def executemany(self, sql: str, lote: list[tuple]):
        self.rows_inserted.extend(lote)

    def close(self):
        pass


class _FakeConn:
    def __init__(self, cols_meta):
        self.cols_meta = cols_meta
        self.executed_sql: list[str] = []
        self.cursor_obj = _FakeCursor()
        self.connection = MagicMock()
        self.connection.dbapi_connection.cursor.return_value = self.cursor_obj

    def execute(self, stmt, params=None):
        sql = str(stmt)
        self.executed_sql.append(sql)
        if "INFORMATION_SCHEMA.COLUMNS" in sql:
            return _FakeResult(self.cols_meta)
        if "SELECT TOP (1) 1 FROM" in sql:
            return _FakeResult([])  # destino vacío -> TABLOCK
        if "INSERT INTO" in sql and "WITH (TABLOCK)" in sql:
            return _FakeResult([], rowcount=len(self.cursor_obj.rows_inserted))
        return _FakeResult([])


class _FakeCtx:
    def __init__(self, conn):
        self._conn = conn

    def _conexion_activa(self):
        return self._conn


def test_p3_dataframe_fast_path_campana_unica_dedup_tiebreaker_y_tablock(monkeypatch):
    proc = object.__new__(BaseFactProcessor)
    proc.engine = MagicMock()
    proc.tabla_origen = "Bronce.Conteo_Fruta"
    proc.tabla_destino = "Silver.Fact_Conteo_Fenologico"
    proc.columna_id = "ID_Conteo_Fruta"
    proc.columnas_clave_unica = [
        "ID_Geografia", "ID_Tiempo", "ID_Variedad", "ID_Estado_Fenologico", "Punto"
    ]
    proc.columna_tiebreaker_timestamp = "Fecha_Registro"
    proc.ids_procesados = []
    proc.ids_rechazados = []
    proc.resumen = {
        "leidos": 0,
        "insertados": 0,
        "rechazados": 0,
        "cuarentena": [],
        "rechazados_ids": [],
        "resueltos_por_tiebreaker": 0,
    }

    llamadas_campana: list[tuple] = []

    def _fake_campana(id_geo, id_var, fecha, engine, id_modulo_catalogo=None):
        llamadas_campana.append((id_geo, id_var, id_modulo_catalogo, fecha))
        return 42

    import mdm.lookup as mod_lookup
    monkeypatch.setattr(mod_lookup, "obtener_id_campana", _fake_campana)

    df_payload = pd.DataFrame({
        "ID_Geografia": [10, 10, 10],
        "_id_modulo_catalogo": [1, 1, 1],
        "ID_Tiempo": [20260313, 20260313, 20260313],
        "ID_Variedad": [2, 2, 2],
        "ID_Personal": [5, 5, 5],
        "ID_Estado_Fenologico": [1, 1, 2],  # primeras 2 colisionan en clave única
        "Cantidad_Organos": [5, 9, 12],
        "Plantas_Productivas": pd.array([4, pd.NA, 3], dtype="Int64"),
        "Punto": [1, 1, 1],
        "Fecha_Evento": pd.to_datetime(["2026-03-13", "2026-03-13", "2026-03-13"]),
        "Fecha_Registro": pd.to_datetime([
            "2026-03-13 06:00:00",
            "2026-03-13 08:00:00",  # más reciente -> debe ganar (Cantidad_Organos=9)
            None,
        ]),
        "Estado_DQ": ["OK", "OK", "OK"],
        "id_origen_rastreo": [101, 102, 103],
    })

    cols_meta = [
        ("ID_Geografia", "NO"),
        ("ID_Tiempo", "NO"),
        ("ID_Variedad", "NO"),
        ("ID_Personal", "NO"),
        ("ID_Estado_Fenologico", "NO"),
        ("Cantidad_Organos", "YES"),
        ("Plantas_Productivas", "YES"),
        ("Punto", "YES"),
        ("Fecha_Evento", "YES"),
        ("Fecha_Registro", "YES"),
        ("Estado_DQ", "YES"),
        ("ID_Campana", "YES"),
    ]
    conn = _FakeConn(cols_meta)
    proc._ejecutar_insercion_masiva_segura(_FakeCtx(conn), df_payload, "#Temp_P3")

    # Solo 1 combinación única de (geo, var, mod, fecha) -> 1 llamada a obtener_id_campana
    assert len(llamadas_campana) == 1
    assert proc.resumen["resueltos_por_tiebreaker"] == 1
    assert proc.resumen["insertados"] == 2
    assert any("WITH (TABLOCK)" in s for s in conn.executed_sql)

    # Verificar que los valores insertados en #Temp son tipos nativos Python (None en vez de pd.NA/NaT)
    assert len(conn.cursor_obj.rows_inserted) == 2
    cantidades = sorted(row[6] for row in conn.cursor_obj.rows_inserted)
    assert cantidades == [9, 12]
    for row in conn.cursor_obj.rows_inserted:
        # Plantas_Productivas es int o None (nunca pd.NA)
        assert row[7] is None or isinstance(row[7], int)
        # Fecha_Evento es datetime.datetime
        assert isinstance(row[9], datetime.datetime)
        # Fecha_Registro es datetime.datetime o None (nunca NaT)
        assert row[10] is None or isinstance(row[10], datetime.datetime)
        # ID_Campana inyectada
        assert row[-1] == 42


# ── P4: _limpiar_fact_destino con TRUNCATE + fallback DELETE ──────────────────

class _FakeEngineLimpiar:
    def __init__(self, filas_antes: int, fallar_truncate: bool = False):
        self.filas_antes = filas_antes
        self.fallar_truncate = fallar_truncate
        self.sqls: list[str] = []

    @contextmanager
    def connect(self):
        engine = self

        class _C:
            def execute(self, stmt):
                engine.sqls.append(str(stmt))
                m = MagicMock()
                m.scalar.return_value = engine.filas_antes
                return m

        yield _C()

    @contextmanager
    def begin(self):
        engine = self

        class _C:
            def execute(self, stmt):
                sql = str(stmt)
                engine.sqls.append(sql)
                if engine.fallar_truncate and "TRUNCATE TABLE" in sql:
                    raise RuntimeError("Cannot truncate table referenced by FK")
                return MagicMock()

        yield _C()


def test_p4_limpiar_fact_destino_usa_truncate():
    eng = _FakeEngineLimpiar(filas_antes=5000, fallar_truncate=False)
    n = mod_pipeline._limpiar_fact_destino(eng, "Silver.Fact_Conteo_Fenologico")
    assert n == 5000
    assert any("TRUNCATE TABLE Silver.Fact_Conteo_Fenologico" in s for s in eng.sqls)
    assert not any("DELETE FROM" in s for s in eng.sqls)


def test_p4_limpiar_fact_destino_fallback_delete_si_falla_truncate():
    eng = _FakeEngineLimpiar(filas_antes=5000, fallar_truncate=True)
    n = mod_pipeline._limpiar_fact_destino(eng, "Silver.Fact_Conteo_Fenologico")
    assert n == 5000
    assert any("TRUNCATE TABLE Silver.Fact_Conteo_Fenologico" in s for s in eng.sqls)
    assert any("DELETE FROM Silver.Fact_Conteo_Fenologico" in s for s in eng.sqls)


def test_p4_limpiar_fact_destino_omite_si_ya_vacia():
    eng = _FakeEngineLimpiar(filas_antes=0, fallar_truncate=False)
    n = mod_pipeline._limpiar_fact_destino(eng, "Silver.Fact_Conteo_Fenologico")
    assert n == 0
    assert not any("TRUNCATE TABLE" in s for s in eng.sqls)
    assert not any("DELETE FROM" in s for s in eng.sqls)
