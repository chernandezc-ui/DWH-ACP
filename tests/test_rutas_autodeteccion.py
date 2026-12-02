"""
tests/test_rutas_autodeteccion.py
=================================
Pruebas unitarias para ACP_CARPETA_ENTRADA y auto-detección de tabla Bronce
por encabezados Excel (carpeta única sin necesidad de 23 subcarpetas).
"""

from __future__ import annotations

from pathlib import Path
import sys

import openpyxl

_DIR_RAIZ = Path(__file__).resolve().parents[1]
_DIR_ETL = _DIR_RAIZ / "ETL"
if str(_DIR_ETL) not in sys.path:
    sys.path.insert(0, str(_DIR_ETL))

from bronce import rutas


def test_obtener_carpeta_entrada_respeta_env(monkeypatch, tmp_path):
    monkeypatch.setenv("ACP_CARPETA_ENTRADA", str(tmp_path))
    assert rutas.obtener_carpeta_entrada() == tmp_path


def test_clasificar_encabezados_detecta_tablas_distintivas():
    assert rutas.clasificar_encabezados({"fecha", "kg_neto_mp", "centro", "lote"}) == "data_sap"
    assert rutas.clasificar_encabezados({"fecha", "temperatura", "humedad_relativa", "radiacion_solar"}) == "telemetria_clima"
    assert rutas.clasificar_encabezados({"fecha", "dni", "horas_normales", "labor"}) == "tareos"
    assert rutas.clasificar_encabezados({"fecha", "color_cinta", "organo", "estado_fenologico"}) == "ciclos_fenologicos"
    # Sin coincidencias suficientes → None
    assert rutas.clasificar_encabezados({"columna_x", "columna_y"}) is None


def test_listar_carpetas_auto_detecta_excel_generico_en_carpeta_unica(monkeypatch, tmp_path):
    monkeypatch.setenv("ACP_CARPETA_ENTRADA", str(tmp_path))

    # Archivo con nombre genérico (no contiene 'data_sap') pero con columnas SAP
    xlsx_sap = tmp_path / "Reporte_Noviembre_Final.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Fecha_Contabilizacion", "Centro", "Material", "Kg_Neto_MP"])
    ws.append(["2026-11-30", "1001", "ARANDANO", 125.5])
    wb.save(xlsx_sap)
    wb.close()

    # Archivo temporal de Excel (~$) debe ignorarse
    (tmp_path / "~$Reporte_Noviembre_Final.xlsx").write_bytes(b"temp")

    pendientes = rutas.listar_carpetas_con_archivos()
    assert len(pendientes) == 1
    carpeta, ruta_arch, tabla = pendientes[0]
    assert carpeta == "data_sap"
    assert ruta_arch == xlsx_sap
    assert tabla == "Bronce.Data_SAP"
