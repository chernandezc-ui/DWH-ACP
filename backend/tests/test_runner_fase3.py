"""
backend/tests/test_runner_fase3.py
==================================
Pruebas unitarias de Fase 3 (Task Scheduler integrado en runner + API /programaciones):
  - Cálculo de próxima ejecución en America/Lima (UTC-5) para DIARIO, SEMANAL, INTERVALO_HORAS
  - Garantía estricta de Proxima_Ejecucion_UTC > referencia_utc (anti-tormenta catchup)
  - Validación Pydantic de PeticionCrearProgramacion (coherencia de frecuencia y modo)
  - Serialización de comentario acotada a <= 500 caracteres
  - Sin GETDATE() en repo_programaciones.py (solo SYSUTCDATETIME())
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from unittest.mock import patch
import pytest
from pydantic import ValidationError

_DIR_RAIZ = Path(__file__).resolve().parents[2]
_DIR_BACKEND = _DIR_RAIZ / "backend"
for p in (str(_DIR_RAIZ), str(_DIR_BACKEND)):
    if p not in sys.path:
        sys.path.insert(0, p)

import repositorios.repo_programaciones as r_prog
import runner.runner as runner_mod
from schemas.etl.peticion import PeticionCrearProgramacion


def test_repo_programaciones_usa_sysutcdatetime_sin_getdate():
    src = (_DIR_RAIZ / "backend/repositorios/repo_programaciones.py").read_text(encoding="utf-8")
    assert "GETDATE()" not in src
    assert "SYSUTCDATETIME()" in src


def test_calcular_proxima_diario_lima_utc_mismo_dia():
    # 05:00 Lima == 10:00 UTC; pedir 06:00 Lima debe dar 11:00 UTC del mismo día
    ref = datetime(2026, 11, 30, 10, 0, 0, tzinfo=timezone.utc)
    proxima = r_prog.calcular_proxima_ejecucion_utc(
        "DIARIO",
        hora_ejecucion="06:00",
        zona_horaria="America/Lima",
        referencia_utc=ref,
    )
    assert proxima == datetime(2026, 11, 30, 11, 0, 0)


def test_calcular_proxima_diario_lima_utc_dia_siguiente_si_ya_paso():
    # 06:00 Lima == 11:00 UTC; si ya son las 11:00 UTC, pasa al día siguiente 11:00 UTC
    ref = datetime(2026, 11, 30, 11, 0, 0, tzinfo=timezone.utc)
    proxima = r_prog.calcular_proxima_ejecucion_utc(
        "DIARIO",
        hora_ejecucion="06:00",
        zona_horaria="America/Lima",
        referencia_utc=ref,
    )
    assert proxima == datetime(2026, 12, 1, 11, 0, 0)


def test_calcular_proxima_semanal_salta_al_siguiente_dia_habil():
    # 2026-11-30 es Lunes 12:00 UTC (07:00 Lima). Programado MIE a las 06:00 Lima → 2026-12-02 11:00 UTC
    ref = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)
    proxima = r_prog.calcular_proxima_ejecucion_utc(
        "SEMANAL",
        hora_ejecucion="06:00",
        dias_semana=["MIE", "VIE"],
        zona_horaria="America/Lima",
        referencia_utc=ref,
    )
    assert proxima == datetime(2026, 12, 2, 11, 0, 0)


def test_calcular_proxima_intervalo_horas():
    ref = datetime(2026, 11, 30, 10, 15, 30, tzinfo=timezone.utc)
    proxima = r_prog.calcular_proxima_ejecucion_utc(
        "INTERVALO_HORAS",
        intervalo_horas=4,
        referencia_utc=ref,
    )
    assert proxima == datetime(2026, 11, 30, 14, 15, 30)


def test_construir_comentario_programacion_respeta_limite_500():
    prog = {
        "id_programacion": 99,
        "nombre": "A" * 120,
        "modo_ejecucion": "completo",
        "facts": [],
        "incluir_dependencias": True,
        "refrescar_gold": True,
        "forzar_relectura": False,
    }
    comentario = r_prog._construir_comentario_programacion(prog)
    assert len(comentario) <= 500


def test_schema_programacion_valida_coherencia():
    ok = PeticionCrearProgramacion(
        nombre="Carga diaria",
        tipo_frecuencia="DIARIO",
        hora_ejecucion="06:30",
        modo_ejecucion="completo",
    )
    assert ok.hora_ejecucion == "06:30"

    with pytest.raises(ValidationError):
        PeticionCrearProgramacion(
            nombre="Semanal sin dias",
            tipo_frecuencia="SEMANAL",
            hora_ejecucion="06:30",
            dias_semana=None,
        )

    with pytest.raises(ValidationError):
        PeticionCrearProgramacion(
            nombre="Facts vacias",
            tipo_frecuencia="INTERVALO_HORAS",
            intervalo_horas=2,
            modo_ejecucion="facts",
            facts=[],
        )


def test_migracion_fase73_registrada_y_usa_sysutcdatetime():
    manifest = json.loads(
        (_DIR_RAIZ / "ETL/sql_migrations/manifest.json").read_text(encoding="utf-8")
    )
    nombre = "fase73_control_vistas_y_purga_utc.sql"
    assert nombre in manifest["migrations"]
    sql = (_DIR_RAIZ / "ETL/sql_migrations" / nombre).read_text(encoding="utf-8")
    assert "GETDATE()" not in sql
    assert "SYSUTCDATETIME()" in sql
    assert "Control.vw_Corridas_Activas" in sql
    assert "Control.vw_Cola_Comandos" in sql
    assert "Control.sp_Purgar_Historial_Control" in sql


def test_purga_diaria_solo_corre_en_idle_a_partir_de_las_3am_una_vez_al_dia():
    runner_mod._ULTIMA_PURGA_FECHA_LOCAL = None
    runner_mod._ESTADO_WORKER_ACTUAL = "IDLE"

    # 02:30 Lima == 07:30 UTC → aún no corre
    antes_3am = datetime(2026, 11, 30, 7, 30, 0, tzinfo=timezone.utc)
    # 03:15 Lima == 08:15 UTC → debe correr 1 sola vez hoy
    despues_3am = datetime(2026, 11, 30, 8, 15, 0, tzinfo=timezone.utc)

    with patch.object(
        runner_mod.r_corrida,
        "ejecutar_purga_historial_control",
        return_value={"Eventos_Eliminados": 10},
    ) as mock_purga:
        assert runner_mod._intentar_purga_diaria(antes_3am) is False
        mock_purga.assert_not_called()

        # Si está ejecutando un ETL, no corre
        runner_mod._ESTADO_WORKER_ACTUAL = "EJECUTANDO"
        assert runner_mod._intentar_purga_diaria(despues_3am) is False
        mock_purga.assert_not_called()

        # En IDLE a las 03:15 Lima → corre 1 vez
        runner_mod._ESTADO_WORKER_ACTUAL = "IDLE"
        assert runner_mod._intentar_purga_diaria(despues_3am) is True
        mock_purga.assert_called_once()

        # Segunda llamada el mismo día → no repite
        assert runner_mod._intentar_purga_diaria(despues_3am) is False
        mock_purga.assert_called_once()
