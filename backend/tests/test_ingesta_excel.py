"""
backend/tests/test_ingesta_excel.py
===================================
Pruebas unitarias para /api/v1/ingesta/excel/archivos (GET/DELETE) y
/api/v1/ingesta/excel/subir (POST con auto-detección por nombre y encabezados).
"""

from __future__ import annotations

import asyncio
import io
from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import HTTPException, UploadFile
import openpyxl
import pytest

_DIR_RAIZ = Path(__file__).resolve().parents[2]
_DIR_BACKEND = _DIR_RAIZ / "backend"
for p in (str(_DIR_RAIZ), str(_DIR_BACKEND)):
    if p not in sys.path:
        sys.path.insert(0, p)

import api.rutas_ingesta as rutas_ingesta


def _crear_bytes_excel_sap() -> bytes:
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.append(["Fecha_Contabilizacion", "Centro", "Material", "Kg_Neto_MP"])
    ws.append(["2026-11-30", "1001", "ARANDANO", 42.5])
    buf = io.BytesIO()
    wb.save(buf)
    wb.close()
    return buf.getvalue()


def _fake_request():
    return SimpleNamespace(
        url="http://test/api/v1/ingesta/excel/subir",
        headers={},
        client=SimpleNamespace(host="127.0.0.1"),
        state=SimpleNamespace(request_id="req-1"),
    )


def _fake_user():
    return SimpleNamespace(nombre_usuario="tester")


def test_subir_listar_y_eliminar_excel_auto_detectado_por_encabezados(monkeypatch, tmp_path):
    monkeypatch.setenv("ACP_CARPETA_ENTRADA", str(tmp_path))

    contenido = _crear_bytes_excel_sap()
    upload = UploadFile(filename="Archivo_Noviembre_2026.xlsx", file=io.BytesIO(contenido))

    with patch.object(rutas_ingesta, "registrar_accion", new=AsyncMock()):
        res_subir = asyncio.run(
            rutas_ingesta.subir_archivo_excel(
                request=_fake_request(),
                archivo=upload,
                carpeta_destino="AUTO",
                sobreescribir=True,
                usuario=_fake_user(),
            )
        )

    assert res_subir["ok"] is True
    assert res_subir["carpeta"] == "data_sap"
    assert (tmp_path / "data_sap" / "Archivo_Noviembre_2026.xlsx").exists()

    lista = asyncio.run(rutas_ingesta.listar_archivos_excel(estado="entrada"))
    assert "data_sap" in lista["carpetas"]
    assert len(lista["archivos"]) == 1
    assert lista["archivos"][0]["carpeta"] == "data_sap"
    assert lista["archivos"][0]["nombre"] == "Archivo_Noviembre_2026.xlsx"

    with patch.object(rutas_ingesta, "registrar_accion", new=AsyncMock()):
        res_del = asyncio.run(
            rutas_ingesta.eliminar_archivo_excel(
                request=_fake_request(),
                carpeta="data_sap",
                nombre="Archivo_Noviembre_2026.xlsx",
                usuario=_fake_user(),
            )
        )
    assert res_del["ok"] is True
    assert not (tmp_path / "data_sap" / "Archivo_Noviembre_2026.xlsx").exists()


def test_subir_rechaza_extension_no_excel():
    upload = UploadFile(filename="malicioso.exe", file=io.BytesIO(b"MZ"))
    with pytest.raises(HTTPException) as exc:
        asyncio.run(
            rutas_ingesta.subir_archivo_excel(
                request=_fake_request(),
                archivo=upload,
                carpeta_destino="AUTO",
                sobreescribir=True,
                usuario=_fake_user(),
            )
        )
    assert exc.value.status_code == 400
