"""
schemas/etl/peticion.py
========================
Schemas de ENTRADA para el módulo ETL.
Versión 2: iniciado_por se elimina del body — se extrae del token JWT.
"""

import re
from typing import Literal

from pydantic import BaseModel, Field, field_validator, model_validator

from nucleo.etl_catalogo import listar_facts_disponibles


def _obtener_facts_validos() -> frozenset[str]:
    try:
        return frozenset(f["nombre_fact"] for f in listar_facts_disponibles())
    except Exception:
        return frozenset()  # fallback vacío si ETL no está en path (tests, CI, etc.)


_FACTS_VALIDOS: frozenset[str] = _obtener_facts_validos()

_PATRON_FACT = re.compile(r"^[A-Za-z0-9_]+$")


class PeticionIniciarCorrida(BaseModel):
    """
    Cuerpo de la petición para iniciar una corrida del pipeline ETL.

    IMPORTANTE: el campo 'iniciado_por' ya no es parte del body.
    El backend lo deriva del usuario autenticado (JWT).
    """
    comentario: str | None = Field(
        default=None,
        description="Comentario opcional para registrar en la auditoría.",
        max_length=500,
    )
    modo_ejecucion: Literal["completo", "facts"] = Field(
        default="completo",
        description="Modo de corrida. 'facts' habilita reproceso dirigido.",
    )
    facts: list[str] | None = Field(
        default=None,
        description="Facts a reprocesar cuando modo_ejecucion='facts'.",
        max_length=20,
    )
    incluir_dependencias: bool = Field(
        default=True,
        description="Ejecuta dimensiones y SPs dependientes antes del reproceso.",
    )
    refrescar_gold: bool = Field(
        default=True,
        description="Refresca los marts Gold impactados.",
    )
    forzar_relectura_bronce: bool = Field(
        default=True,
        description="Reabre filas PROCESADO/RECHAZADO en Bronce antes del reproceso.",
    )

    @field_validator("facts")
    @classmethod
    def validar_facts(cls, v: list[str] | None) -> list[str] | None:
        if not v:
            return v
        for fact in v:
            if not _PATRON_FACT.match(fact):
                raise ValueError(f"Nombre de fact con caracteres no permitidos: {fact!r}")
            if fact not in _FACTS_VALIDOS:
                raise ValueError(f"Fact desconocido: {fact!r}. Válidos: {sorted(_FACTS_VALIDOS)}")
        return v

    @model_validator(mode="after")
    def validar_modo_y_facts(self) -> "PeticionIniciarCorrida":
        if self.modo_ejecucion == "facts" and not self.facts:
            raise ValueError("facts es obligatorio cuando modo_ejecucion='facts'.")
        return self


_PATRON_HORA_HHMM = re.compile(r"^(?:[01]\d|2[0-3]):[0-5]\d$")
_DIAS_SEMANA_VALIDOS = frozenset({"LUN", "MAR", "MIE", "JUE", "VIE", "SAB", "DOM"})


class PeticionCrearProgramacion(BaseModel):
    """Petición para crear una tarea programada ETL (Control.Programacion_ETL)."""
    nombre: str = Field(min_length=2, max_length=120)
    descripcion: str | None = Field(default=None, max_length=300)
    activo: bool = Field(default=True)
    tipo_frecuencia: Literal["DIARIO", "SEMANAL", "INTERVALO_HORAS"] = Field(default="DIARIO")
    zona_horaria: str = Field(default="America/Lima", max_length=50)
    hora_ejecucion: str | None = Field(default="06:00", description="Formato HH:MM en zona_horaria.")
    dias_semana: list[str] | None = Field(default=None, description="Ej: ['LUN','MIE','VIE'].")
    intervalo_horas: int | None = Field(default=None, ge=1, le=168)
    modo_ejecucion: Literal["completo", "facts"] = Field(default="completo")
    facts: list[str] | None = Field(default=None, max_length=20)
    incluir_dependencias: bool = Field(default=True)
    refrescar_gold: bool = Field(default=True)
    forzar_relectura: bool = Field(default=False)
    max_reintentos: int = Field(default=1, ge=0, le=5)
    timeout_seg: int = Field(default=3600, ge=60, le=14400)
    evitar_solapamiento: bool = Field(default=True)

    @field_validator("hora_ejecucion")
    @classmethod
    def validar_hora(cls, v: str | None) -> str | None:
        if v is None or v == "":
            return None
        if not _PATRON_HORA_HHMM.match(v.strip()):
            raise ValueError("hora_ejecucion debe tener formato HH:MM (00:00 a 23:59).")
        return v.strip()

    @field_validator("dias_semana")
    @classmethod
    def validar_dias(cls, v: list[str] | None) -> list[str] | None:
        if not v:
            return None
        normalizados: list[str] = []
        for d in v:
            norm = str(d).strip().upper()[:3]
            if norm not in _DIAS_SEMANA_VALIDOS:
                raise ValueError(f"Día inválido: {d!r}. Válidos: LUN, MAR, MIE, JUE, VIE, SAB, DOM.")
            if norm not in normalizados:
                normalizados.append(norm)
        return normalizados

    @field_validator("facts")
    @classmethod
    def validar_facts_prog(cls, v: list[str] | None) -> list[str] | None:
        if not v:
            return None
        for fact in v:
            if not _PATRON_FACT.match(fact):
                raise ValueError(f"Nombre de fact con caracteres no permitidos: {fact!r}")
            if _FACTS_VALIDOS and fact not in _FACTS_VALIDOS:
                raise ValueError(f"Fact desconocido: {fact!r}.")
        return v

    @model_validator(mode="after")
    def validar_coherencia(self) -> "PeticionCrearProgramacion":
        if self.tipo_frecuencia in ("DIARIO", "SEMANAL") and not self.hora_ejecucion:
            raise ValueError("hora_ejecucion (HH:MM) es obligatoria para DIARIO y SEMANAL.")
        if self.tipo_frecuencia == "SEMANAL" and not self.dias_semana:
            raise ValueError("dias_semana es obligatorio cuando tipo_frecuencia='SEMANAL'.")
        if self.tipo_frecuencia == "INTERVALO_HORAS" and not self.intervalo_horas:
            raise ValueError("intervalo_horas es obligatorio cuando tipo_frecuencia='INTERVALO_HORAS'.")
        if self.modo_ejecucion == "facts" and not self.facts:
            raise ValueError("facts es obligatorio cuando modo_ejecucion='facts'.")
        return self


class PeticionActualizarProgramacion(BaseModel):
    """Petición parcial (PATCH) para editar o pausar/activar una programación ETL."""
    nombre: str | None = Field(default=None, min_length=2, max_length=120)
    descripcion: str | None = Field(default=None, max_length=300)
    activo: bool | None = Field(default=None)
    tipo_frecuencia: Literal["DIARIO", "SEMANAL", "INTERVALO_HORAS"] | None = Field(default=None)
    zona_horaria: str | None = Field(default=None, max_length=50)
    hora_ejecucion: str | None = Field(default=None)
    dias_semana: list[str] | None = Field(default=None)
    intervalo_horas: int | None = Field(default=None, ge=1, le=168)
    modo_ejecucion: Literal["completo", "facts"] | None = Field(default=None)
    facts: list[str] | None = Field(default=None, max_length=20)
    incluir_dependencias: bool | None = Field(default=None)
    refrescar_gold: bool | None = Field(default=None)
    forzar_relectura: bool | None = Field(default=None)
    max_reintentos: int | None = Field(default=None, ge=0, le=5)
    timeout_seg: int | None = Field(default=None, ge=60, le=14400)
    evitar_solapamiento: bool | None = Field(default=None)

    @field_validator("hora_ejecucion")
    @classmethod
    def validar_hora(cls, v: str | None) -> str | None:
        if v is None or v == "":
            return None
        if not _PATRON_HORA_HHMM.match(v.strip()):
            raise ValueError("hora_ejecucion debe tener formato HH:MM (00:00 a 23:59).")
        return v.strip()

    @field_validator("dias_semana")
    @classmethod
    def validar_dias(cls, v: list[str] | None) -> list[str] | None:
        if v is None:
            return None
        normalizados: list[str] = []
        for d in v:
            norm = str(d).strip().upper()[:3]
            if norm not in _DIAS_SEMANA_VALIDOS:
                raise ValueError(f"Día inválido: {d!r}.")
            if norm not in normalizados:
                normalizados.append(norm)
        return normalizados

    @field_validator("facts")
    @classmethod
    def validar_facts_prog(cls, v: list[str] | None) -> list[str] | None:
        if v is None:
            return None
        for fact in v:
            if not _PATRON_FACT.match(fact):
                raise ValueError(f"Nombre de fact con caracteres no permitidos: {fact!r}")
            if _FACTS_VALIDOS and fact not in _FACTS_VALIDOS:
                raise ValueError(f"Fact desconocido: {fact!r}.")
        return v
