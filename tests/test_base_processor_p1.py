"""Tests unitarios para la palanca P1 en _base_processor.py y micro-fix de _paso() en pipeline.py."""

from __future__ import annotations

import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

RAIZ = Path(__file__).resolve().parents[1]
ETL_DIR = RAIZ / "ETL"
if str(ETL_DIR) not in sys.path:
    sys.path.insert(0, str(ETL_DIR))

from silver.facts._base_processor import BaseFactProcessor  # noqa: E402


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
        self.calls: list[tuple[str, list[tuple]]] = []

    def executemany(self, sql: str, lote: list[tuple]):
        self.calls.append((sql, list(lote)))

    def close(self):
        pass


class _FakeConnection:
    def __init__(self, cols_meta: list[tuple[str, str]], destino_vacio: bool, merge_counts=None):
        self.cols_meta = cols_meta
        self.destino_vacio = destino_vacio
        self.merge_counts = merge_counts or []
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
            return _FakeResult([] if self.destino_vacio else [(1,)])
        if "MERGE " in sql and "GROUP BY accion" in sql:
            return _FakeResult(self.merge_counts)
        if "INSERT INTO" in sql and "WITH (TABLOCK)" in sql:
            return _FakeResult([], rowcount=2)
        if "SELECT tmp.[id_origen_rastreo]" in sql:
            return _FakeResult([])
        if "INSERT INTO" in sql and "WHERE NOT EXISTS" in sql:
            return _FakeResult([], rowcount=2)
        return _FakeResult([])


class _DummyFactProcessor(BaseFactProcessor):
    columna_tiebreaker_timestamp = "Fecha_Sistema"

    def __init__(self):
        # Evita consultas reales a Control.Parametros_Pipeline en unit tests
        self.engine = MagicMock()
        self.tabla_origen = "Bronce.Conteo_Fruta"
        self.tabla_destino = "Silver.Fact_Conteo_Fenologico"
        self.columna_id = "ID_Conteo_Fruta"
        self.columnas_clave_unica = [
            "ID_Geografia",
            "ID_Tiempo",
            "ID_Variedad",
            "ID_Estado_Fenologico",
            "Punto",
        ]
        self.ids_procesados = []
        self.ids_rechazados = []
        self.resumen = {
            "leidos": 0,
            "insertados": 0,
            "rechazados": 0,
            "cuarentena": [],
            "rechazados_ids": [],
            "resueltos_por_tiebreaker": 0,
        }

    def _construir_payload(self, df_bronce):
        return []


def _muestra_payload() -> list[dict]:
    return [
        {
            "id_origen_rastreo": 1,
            "ID_Geografia": 10,
            "ID_Tiempo": 20260101,
            "ID_Variedad": 1,
            "ID_Estado_Fenologico": 2,
            "Punto": 1,
            "ID_Campana": 5,
            "Valor": 12.5,
            "Fecha_Sistema": "2026-01-01 10:00:00",
        },
        {
            "id_origen_rastreo": 2,
            "ID_Geografia": 10,
            "ID_Tiempo": 20260101,
            "ID_Variedad": 1,
            "ID_Estado_Fenologico": 2,
            "Punto": 2,
            "ID_Campana": 5,
            "Valor": 15.0,
            "Fecha_Sistema": "2026-01-01 10:05:00",
        },
    ]


class _FakeContexto:
    def __init__(self, conexion):
        self.conexion = conexion

    def _conexion_activa(self):
        return self.conexion


COLS_META = [
    ("ID_Geografia", "NO"),
    ("ID_Tiempo", "NO"),
    ("ID_Variedad", "NO"),
    ("ID_Estado_Fenologico", "NO"),
    ("Punto", "YES"),
    ("ID_Campana", "YES"),
    ("Valor", "YES"),
    ("Fecha_Sistema", "YES"),
]


def test_fast_path_insert_tablock_cuando_destino_vacio():
    proc = _DummyFactProcessor()
    conn = _FakeConnection(COLS_META, destino_vacio=True)

    proc._ejecutar_insercion_masiva_segura(_FakeContexto(conn), _muestra_payload(), "#Temp_Test")

    assert proc.resumen["insertados"] == 2
    assert any("WITH (TABLOCK)" in sql for sql in conn.executed_sql)
    assert not any("MERGE " in sql for sql in conn.executed_sql)
    assert not any("WHERE NOT EXISTS" in sql for sql in conn.executed_sql)
    # #Temp creada una vez y limpiada al final
    assert sum(1 for sql in conn.executed_sql if "CREATE TABLE #Temp_" in sql) == 1
    assert sum(1 for sql in conn.executed_sql if "DROP TABLE #Temp_" in sql) == 2


def test_merge_incremental_usa_on_sargable_y_output_agregado():
    proc = _DummyFactProcessor()
    conn = _FakeConnection(
        COLS_META,
        destino_vacio=False,
        merge_counts=[("INSERT", 1), ("UPDATE", 1)],
    )

    proc._ejecutar_insercion_masiva_segura(_FakeContexto(conn), _muestra_payload(), "#Temp_Test")

    assert proc.resumen["insertados"] == 1
    assert proc.resumen["actualizados_por_tiebreaker"] == 1

    merge_sqls = [sql for sql in conn.executed_sql if "MERGE " in sql]
    assert len(merge_sqls) == 1
    sql_merge = merge_sqls[0]

    # Columnas NOT NULL usan '='; columna nullable (Punto) usa IS NOT DISTINCT FROM
    assert "src.[ID_Geografia] = dest.[ID_Geografia]" in sql_merge
    assert "src.[ID_Tiempo] = dest.[ID_Tiempo]" in sql_merge
    assert "src.[Punto] IS NOT DISTINCT FROM dest.[Punto]" in sql_merge
    assert "IS NULL AND" not in sql_merge

    # Conteo agregado en SQL en vez de retornar 1 fila por registro
    assert "DECLARE @acciones TABLE" in sql_merge
    assert "OUTPUT $action INTO @acciones (accion)" in sql_merge
    assert "SELECT accion, COUNT(*) AS total FROM @acciones GROUP BY accion" in sql_merge


def test_insert_not_exists_sin_tiebreaker_usa_on_sargable():
    class _SinTiebreakerProcessor(_DummyFactProcessor):
        columna_tiebreaker_timestamp = None

    proc = _SinTiebreakerProcessor()
    conn = _FakeConnection(COLS_META, destino_vacio=False)

    proc._ejecutar_insercion_masiva_segura(_FakeContexto(conn), _muestra_payload(), "#Temp_Test")

    assert proc.resumen["insertados"] == 2
    insert_sqls = [sql for sql in conn.executed_sql if "WHERE NOT EXISTS" in sql]
    assert len(insert_sqls) == 1
    assert "tmp.[ID_Geografia] = dest.[ID_Geografia]" in insert_sqls[0]
    assert "tmp.[Punto] IS NOT DISTINCT FROM dest.[Punto]" in insert_sqls[0]
    assert "IS NULL AND" not in insert_sqls[0]


def test_reutiliza_temp_con_truncate_entre_chunks():
    proc = _DummyFactProcessor()
    proc.chunk_size_insercion = 1
    conn = _FakeConnection(COLS_META, destino_vacio=True)

    proc._ejecutar_insercion_masiva_segura(_FakeContexto(conn), _muestra_payload(), "#Temp_Test")

    # 2 chunks de 1 fila: #Temp se crea 1 sola vez, se trunca 1 vez entre chunks, se inserta 2 veces
    assert sum(1 for sql in conn.executed_sql if "CREATE TABLE #Temp_" in sql) == 1
    assert sum(1 for sql in conn.executed_sql if "TRUNCATE TABLE #Temp_" in sql) == 1
    assert len(conn.cursor_obj.calls) == 2


def test_pipeline_paso_emite_evento_antes_de_imprimir(monkeypatch):
    import pipeline as mod_pipeline

    orden: list[str] = []
    monkeypatch.setattr(mod_pipeline, "_ULTIMO_PASO_SECUENCIAL", None)
    monkeypatch.setattr(mod_pipeline, "_emitir_evento", lambda tipo, *a, **kw: orden.append(f"evento:{tipo}"))
    monkeypatch.setattr(mod_pipeline, "_imprimir", lambda *a, **kw: orden.append("imprimir"))

    mod_pipeline._paso(1, 3, "Prueba paso")

    assert orden == ["evento:paso_inicio", "imprimir"]
