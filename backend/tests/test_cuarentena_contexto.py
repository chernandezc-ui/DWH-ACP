"""
backend/tests/test_cuarentena_contexto.py
=========================================
Pruebas unitarias para el contexto enriquecido de cuarentena (reutilizando
GET /api/v1/cuarentena?id_registro=...&incluir_contexto=true):
  - Clasificación automática: DUPLICADO, GEOGRAFIA_MAESTRO, REGLA_DQ, HOMOLOGACION
  - Desglose de claves compuestas (col1,col2 + val1 | val2) sin truncar
  - Enriquecimiento opcional en servicio_cuarentena sin afectar caché del listado
  - Schema RespuestaCuarentena 100% retrocompatible (contexto opcional)
"""

from __future__ import annotations

import asyncio
from pathlib import Path
import sys
from unittest.mock import patch

_DIR_RAIZ = Path(__file__).resolve().parents[2]
_DIR_BACKEND = _DIR_RAIZ / "backend"
for p in (str(_DIR_RAIZ), str(_DIR_BACKEND)):
    if p not in sys.path:
        sys.path.insert(0, p)

import repositorios.repo_cuarentena as repo_c
import servicios.servicio_cuarentena as svc_c
from schemas.cuarentena.respuesta import RespuestaCuarentena


def test_clasificar_duplicado_con_claves_compuestas():
    res = repo_c.clasificar_incidencia(
        motivo="Registro duplicado dentro del mismo archivo para Silver.Fact_Cosecha_SAP",
        columna_origen="ID_Geografia,ID_Tiempo,ID_Variedad,ID_Condicion_Cultivo,Peso_Neto",
        valor_raw="38938 | 20230720 | 62 | 1 | 2.419",
    )
    assert res["tipo_error"] == "DUPLICADO"
    assert len(res["columnas_afectadas"]) == 5
    assert res["pares_clave_valor"] == [
        {"campo": "ID_Geografia", "valor": "38938"},
        {"campo": "ID_Tiempo", "valor": "20230720"},
        {"campo": "ID_Variedad", "valor": "62"},
        {"campo": "ID_Condicion_Cultivo", "valor": "1"},
        {"campo": "Peso_Neto", "valor": "2.419"},
    ]


def test_clasificar_geografia_regla_dq_y_homologacion():
    geo = repo_c.clasificar_incidencia(
        motivo="Combinación geográfica no encontrada en Dim_Geografia",
        columna_origen="Fundo,Modulo,Cama",
        valor_raw="SAN CARLOS | M01 | 99",
    )
    assert geo["tipo_error"] == "GEOGRAFIA_MAESTRO"

    dq = repo_c.clasificar_incidencia(
        motivo="Valor negativo fuera de rango permitido",
        columna_origen="Peso_Neto",
        valor_raw="-12.5",
    )
    assert dq["tipo_error"] == "REGLA_DQ"

    hom = repo_c.clasificar_incidencia(
        motivo="Variedad no existe en catálogo maestro",
        columna_origen="Variedad",
        valor_raw="VENTURAA",
    )
    assert hom["tipo_error"] == "HOMOLOGACION"
    assert hom["pares_clave_valor"] == [{"campo": "Variedad", "valor": "VENTURAA"}]


def test_listar_cuarentena_con_contexto_reutiliza_endpoint_sin_tocar_cache():
    item = {
        "id_registro": "8220345",
        "tabla_origen": "Bronce.Data_SAP",
        "columna_origen": "ID_Geografia,ID_Tiempo",
        "valor_raw": "38938 | 20230720",
        "valor_corregido": None,
        "nombre_archivo": None,
        "fecha_ingreso": "2026-11-30 09:53:54",
        "estado": "PENDIENTE",
        "motivo": "Registro duplicado dentro del mismo archivo",
        "id_registro_origen": 905112,
    }
    fake_ctx = {
        "tipo_error": "DUPLICADO",
        "columnas_afectadas": ["ID_Geografia", "ID_Tiempo"],
        "pares_clave_valor": [
            {"campo": "ID_Geografia", "valor": "38938"},
            {"campo": "ID_Tiempo", "valor": "20230720"},
        ],
        "tabla_bronce_resuelta": "Bronce.Data_SAP",
        "columna_pk_bronce": "ID_Data_SAP",
        "columnas_resaltadas_bronce": ["Fundo", "Fecha"],
        "fila_bronce": {"ID_Data_SAP": 905112, "Fundo": "SAN CARLOS", "Fecha": "2023-07-20"},
        "fila_original": {"ID_Data_SAP": 876500, "Fundo": "SAN CARLOS", "Fecha": "2023-07-20"},
    }

    with (
        patch.object(
            svc_c.repo,
            "listar_pendientes",
            return_value={"total": 1, "pagina": 1, "tamano": 1, "datos": [dict(item)]},
        ),
        patch.object(svc_c.repo, "obtener_contexto_registro", return_value=fake_ctx) as mock_ctx,
    ):
        res = asyncio.run(
            svc_c.listar_cuarentena(
                pagina=1,
                tamano=1,
                estado_filtro=None,
                id_registro="8220345",
                incluir_contexto=True,
            )
        )

    mock_ctx.assert_called_once()
    modelo = RespuestaCuarentena(**res["datos"][0])
    assert modelo.contexto is not None
    assert modelo.contexto.tipo_error == "DUPLICADO"
    assert modelo.contexto.fila_original["ID_Data_SAP"] == 876500
    assert modelo.contexto.fila_bronce["ID_Data_SAP"] == 905112


def test_resolver_valor_legible_dimensiones():
    class _FakeConn:
        def execute(self, stmt, params=None):
            sql = str(stmt)
            if "Dim_Variedad" in sql:
                return type("R", (), {"fetchone": lambda self: ("VENTURA",)})()
            if "Dim_Condicion_Cultivo" in sql:
                return type("R", (), {"fetchone": lambda self: ("Convencional", "Sustrato")})()
            if "Dim_Geografia" in sql:
                return type("R", (), {"fetchone": lambda self: ("SAN CARLOS", "S1", "M01", "T02", None, "14")})()
            return type("R", (), {"fetchone": lambda self: None})()

    con = _FakeConn()
    assert repo_c._resolver_valor_legible_dimension(con, "ID_Tiempo", "20210827") == "27/08/2021"
    assert repo_c._resolver_valor_legible_dimension(con, "ID_Variedad", "57") == "VENTURA"
    assert repo_c._resolver_valor_legible_dimension(con, "ID_Condicion_Cultivo", "1") == "Convencional · Sustrato"
    assert repo_c._resolver_valor_legible_dimension(con, "ID_Geografia", "39434") == "SAN CARLOS · Sec S1 · Mód M01 · Tur T02 · Cama 14"
