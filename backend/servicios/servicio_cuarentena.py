"""
servicios/servicio_cuarentena.py
================================
Lógica para consultar y gestionar registros en MDM.Cuarentena.
Todos los métodos son async — I/O delegado a asyncio.to_thread.
Emite señales Blinker al EventBus al resolver/rechazar.
"""

from __future__ import annotations

import asyncio
import json

from nucleo.cache import cache
from nucleo.excepciones import ErrorRecursoNoEncontrado
from nucleo.logging import obtener_logger
from servicios.event_bus import EventBus
import repositorios.repo_auditoria as repo_auditoria
import repositorios.repo_cuarentena as repo

log = obtener_logger(__name__)


_TTL_CACHE_LISTAR_SEG = 60
_TTL_CACHE_RESUMEN_SEG = 30
_CACHE_PREFIJO_CUARENTENA = "cuarentena:"
_CLAVE_CACHE_RESUMEN = "cuarentena:resumen"


def _clave_cache_listar(pagina: int, tamano: int, tabla_filtro: str | None, estado_filtro: str | None) -> str:
    # La tupla distingue None, textos literales y separadores dentro de filtros.
    return "cuarentena:listar:" + json.dumps([pagina, tamano, tabla_filtro, estado_filtro], ensure_ascii=False)


async def listar_cuarentena(
    pagina: int = 1,
    tamano: int = 20,
    tabla_filtro: str | None = None,
    estado_filtro: str | None = "PENDIENTE",
    id_registro: str | None = None,
    incluir_contexto: bool = False,
) -> dict:
    """
    Read-through cache para el listado principal.
    Cuando se consulta un registro individual con incluir_contexto=True, enriquece
    con la fila real de Bronce (y fila original si es duplicado) sin crear otra ruta.
    """
    usar_cache = not id_registro and not incluir_contexto
    clave = _clave_cache_listar(pagina, tamano, tabla_filtro, estado_filtro)
    if usar_cache:
        cacheado = cache.obtener(clave)
        if cacheado is not None:
            return cacheado

    kwargs_repo: dict = {
        "pagina": pagina,
        "tamano": tamano,
        "tabla_filtro": tabla_filtro,
        "estado_filtro": estado_filtro,
    }
    if id_registro is not None:
        kwargs_repo["id_registro"] = id_registro

    resultado = await asyncio.to_thread(repo.listar_pendientes, **kwargs_repo)

    if incluir_contexto and resultado.get("datos"):
        # Limitar enriquecimiento a máximo 5 filas por llamada para proteger latencia
        for item in resultado["datos"][:5]:
            item["contexto"] = await asyncio.to_thread(repo.obtener_contexto_registro, item)

    if usar_cache:
        try:
            cache.guardar(clave, resultado, ttl_segundos=_TTL_CACHE_LISTAR_SEG)
        except (TypeError, ValueError):
            log.debug("Cache no serializable; salto guardado", extra={"clave": clave})
    return resultado

async def resolver_registro(
    tabla_origen: str,
    id_registro: str,
    valor_canonico: str,
    analista: str,
    comentario: str | None,
) -> dict:
    """Marca un registro de MDM.Cuarentena como RESUELTO."""
    rowcount = await asyncio.to_thread(
        repo.marcar_resuelto,
        tabla_origen=tabla_origen,
        id_registro=id_registro,
        valor_canonico=valor_canonico,
        analista=analista,
    )
    if rowcount == 0:
        raise ErrorRecursoNoEncontrado(f"Registro #{id_registro} en {tabla_origen}")

    await asyncio.to_thread(cache.limpiar_por_prefijo, _CACHE_PREFIJO_CUARENTENA)
    await asyncio.to_thread(
        repo_auditoria.insertar_decision_mdm,
        tabla_origen=tabla_origen,
        id_registro=id_registro,
        valor_canonico=valor_canonico,
        decision="RESUELTO",
        analista=analista,
        comentario=comentario or "",
    )

    EventBus.mdm_decision.send(
        "servicio_cuarentena",
        accion="RESUELTO",
        tabla_origen=tabla_origen,
        id_registro=id_registro,
        analista=analista,
    )
    log.info(
        "Registro de cuarentena resuelto",
        extra={"id_registro": id_registro, "tabla_origen": tabla_origen},
    )
    return {
        "id_registro":  id_registro,
        "estado_nuevo": "RESUELTO",
        "mensaje":      f"Registro resuelto con valor corregido '{valor_canonico}'.",
    }


async def rechazar_registro(
    tabla_origen: str,
    id_registro: str,
    motivo: str,
    analista: str,
) -> dict:
    """Marca un registro de MDM.Cuarentena como DESCARTADO."""
    rowcount = await asyncio.to_thread(
        repo.marcar_descartado,
        tabla_origen=tabla_origen,
        id_registro=id_registro,
        analista=analista,
    )
    if rowcount == 0:
        raise ErrorRecursoNoEncontrado(f"Registro #{id_registro} en {tabla_origen}")

    await asyncio.to_thread(cache.limpiar_por_prefijo, _CACHE_PREFIJO_CUARENTENA)
    await asyncio.to_thread(
        repo_auditoria.insertar_decision_mdm,
        tabla_origen=tabla_origen,
        id_registro=id_registro,
        valor_canonico="",
        decision="DESCARTADO",
        analista=analista,
        comentario=motivo,
    )

    EventBus.mdm_decision.send(
        "servicio_cuarentena",
        accion="DESCARTADO",
        tabla_origen=tabla_origen,
        id_registro=id_registro,
        analista=analista,
    )
    log.info(
        "Registro de cuarentena descartado",
        extra={"id_registro": id_registro, "tabla_origen": tabla_origen},
    )
    return {
        "id_registro":  id_registro,
        "estado_nuevo": "DESCARTADO",
        "mensaje":      f"Registro descartado. Motivo: {motivo}",
    }
async def obtener_resumen_cuarentena() -> dict:
    """
    Retorna conteos resumidos por estado.
    Cache TTL corto (30s) para evitar GROUP BY en cada hit del dashboard.
    Se invalida con `cache.limpiar_por_prefijo("cuarentena:")` al resolver/rechazar.
    """
    cacheado = cache.obtener(_CLAVE_CACHE_RESUMEN)
    if cacheado is not None:
        return cacheado

    resumen = await asyncio.to_thread(repo.obtener_resumen)
    try:
        cache.guardar(_CLAVE_CACHE_RESUMEN, resumen, ttl_segundos=_TTL_CACHE_RESUMEN_SEG)
    except (TypeError, ValueError):
        log.debug("Cache de resumen no serializable; salto guardado")
    return resumen
