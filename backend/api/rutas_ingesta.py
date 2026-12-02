"""
api/rutas_ingesta.py
========================
Router /api/v1/ingesta — Carga y Validación de CSV con Polars
"""

from datetime import datetime, timezone
from fastapi import APIRouter, Depends, UploadFile, File, Form, HTTPException, Query, Request
from fastapi.responses import StreamingResponse
import io
import os
from pathlib import Path
import re
import sys
import tempfile
from typing import Annotated, Literal
from nucleo.auth import UsuarioActual, obtener_usuario_actual, require_rol
from nucleo.conexion import obtener_engine
from nucleo.etl_catalogo import es_tabla_consultable
from nucleo.http_utils import obtener_ip_cliente, obtener_request_id
from servicios.servicio_auth import registrar_accion
from servicios.servicio_ingesta import validar_csv_polars

_DIR_ETL = Path(__file__).resolve().parents[2] / "ETL"
if str(_DIR_ETL) not in sys.path:
    sys.path.insert(0, str(_DIR_ETL))

from bronce import rutas as rutas_bronce

_MAX_EXCEL_BYTES = 100 * 1024 * 1024  # 100 MB
_EXT_EXCEL_PERMITIDAS = frozenset({".xlsx", ".xlsm"})

enrutador_ingesta = APIRouter(prefix="/v1/ingesta", tags=["Ingesta"])

@enrutador_ingesta.post(
    "/validar",
    summary="Valida un archivo CSV contra las reglas de la tabla destino",
    description="Lee el CSV en memoria con Polars y devuelve un diagnóstico (filas válidas vs errores). No inserta en Base de Datos.",
    dependencies=[Depends(require_rol("analista_mdm"))], # Asumiendo que se necesita este rol
)
async def validar_archivo(
    archivo: UploadFile = File(...),
    tabla_destino: str = Form(...),
    usuario: Annotated[UsuarioActual, Depends(obtener_usuario_actual)] = None,
):
    if not archivo.filename.endswith(".csv"):
        raise HTTPException(status_code=400, detail="Solo se permiten archivos .csv")
        
    resultado = await validar_csv_polars(archivo, tabla_destino)
    
    if not resultado.get("valido"):
        raise HTTPException(status_code=400, detail=resultado.get("error_general", "Error al procesar el archivo"))
        
    return resultado

@enrutador_ingesta.get(
    "/descargar/{tabla}",
    summary="Descargar los datos actuales de una tabla en formato CSV",
    description="Obtiene todos los registros de la tabla especificada y los retorna como un archivo CSV para facilitar ajustes manuales.",
    dependencies=[Depends(require_rol("analista_mdm"))], 
)
async def descargar_tabla(
    tabla: str,
    usuario: Annotated[UsuarioActual, Depends(obtener_usuario_actual)] = None,
):
    # Sanitizar el nombre de la tabla para evitar SQL Injection (ej. Schema.Tabla)
    if not re.match(r"^[a-zA-Z0-9_.]+$", tabla):
        raise HTTPException(status_code=400, detail="Nombre de tabla inválido")

    # Whitelist desde el catálogo ETL: impide exportar esquemas sensibles
    # (Seguridad.Usuarios, Auditoria, Control…) vía este endpoint (V-03 / IDOR).
    if not es_tabla_consultable(tabla):
        raise HTTPException(status_code=403, detail="La tabla no está disponible para exportación.")

    engine = obtener_engine()
    try:
        import polars as pl
        query = f"SELECT * FROM {tabla}"
        df = pl.read_database(query=query, connection=engine)
        
        # Convertir el DataFrame a un CSV en memoria
        stream = io.BytesIO()
        df.write_csv(stream)
        stream.seek(0)
        
        return StreamingResponse(
            stream,
            media_type="text/csv",
            headers={
                "Content-Disposition": f"attachment; filename={tabla}_export.csv",
                "Access-Control-Expose-Headers": "Content-Disposition"
            }
        )
    except Exception as e:
        # Detalle solo a logs, no al cliente (V-07).
        import logging
        logging.getLogger("ACP_Backend").error(f"Error al exportar tabla {tabla}: {e}")
        raise HTTPException(status_code=500, detail="Error al exportar la tabla.")


# ── Ingesta de archivos Excel (.xlsx) con auto-detección por nombre/encabezados ─

def _base_por_estado(estado: str) -> Path:
    if estado == "procesados":
        return rutas_bronce.CARPETA_PROCESADOS
    if estado == "rechazados":
        return rutas_bronce.CARPETA_RECHAZADOS
    return rutas_bronce.obtener_carpeta_entrada()


def _sanitizar_nombre_archivo(nombre: str) -> str:
    limpio = Path(nombre or "").name.strip()
    if not limpio or limpio in (".", "..") or "/" in limpio or "\\" in limpio:
        raise HTTPException(status_code=400, detail="Nombre de archivo inválido.")
    return limpio


@enrutador_ingesta.get(
    "/excel/archivos",
    summary="Lista archivos Excel en Entrada, Procesados o Rechazados",
    dependencies=[Depends(require_rol("viewer"))],
)
async def listar_archivos_excel(
    estado: Literal["entrada", "procesados", "rechazados"] = Query(default="entrada"),
) -> dict:
    base = _base_por_estado(estado)
    archivos: list[dict] = []

    if base.exists():
        # 1) Subcarpetas mapeadas
        for sub in sorted(base.iterdir(), key=lambda p: p.name.lower()):
            if not sub.is_dir():
                continue
            carpeta_canon = rutas_bronce._resolver_carpeta_canonica(sub.name) or sub.name
            for f in sorted(sub.glob("*.xls*"), key=lambda p: p.stat().st_mtime, reverse=True):
                if f.name.startswith("~$") or f.suffix.lower() not in _EXT_EXCEL_PERMITIDAS:
                    continue
                st = f.stat()
                archivos.append({
                    "carpeta": carpeta_canon,
                    "nombre": f.name,
                    "tamano_bytes": st.st_size,
                    "fecha_modificacion": datetime.fromtimestamp(st.st_mtime, tz=timezone.utc).isoformat(),
                    "estado": estado,
                    "tiene_marca_procesado": rutas_bronce._archivo_tiene_marca_vigente(f),
                })

        # 2) Archivos sueltos en la carpeta raíz (auto-detectados por nombre o encabezados)
        for f in sorted(base.glob("*.xls*"), key=lambda p: p.stat().st_mtime, reverse=True):
            if f.name.startswith("~$") or f.suffix.lower() not in _EXT_EXCEL_PERMITIDAS:
                continue
            st = f.stat()
            detectada = (
                rutas_bronce._inferir_carpeta_por_archivo(f.name)
                or rutas_bronce._inferir_carpeta_por_encabezados(f)
                or "raiz"
            )
            archivos.append({
                "carpeta": detectada,
                "nombre": f.name,
                "tamano_bytes": st.st_size,
                "fecha_modificacion": datetime.fromtimestamp(st.st_mtime, tz=timezone.utc).isoformat(),
                "estado": estado,
                "tiene_marca_procesado": rutas_bronce._archivo_tiene_marca_vigente(f),
            })

    archivos.sort(key=lambda a: a["fecha_modificacion"] or "", reverse=True)
    return {
        "carpetas": sorted(rutas_bronce.RUTAS.keys()),
        "archivos": archivos,
    }


@enrutador_ingesta.post(
    "/excel/subir",
    summary="Sube un archivo Excel (.xlsx) a la carpeta de entrada del ETL",
    dependencies=[Depends(require_rol("analista_mdm"))],
)
async def subir_archivo_excel(
    request: Request,
    archivo: UploadFile = File(...),
    carpeta_destino: str | None = Form(default=None),
    sobreescribir: bool = Form(default=True),
    usuario: Annotated[UsuarioActual, Depends(obtener_usuario_actual)] = None,
) -> dict:
    nombre = _sanitizar_nombre_archivo(archivo.filename or "")
    if Path(nombre).suffix.lower() not in _EXT_EXCEL_PERMITIDAS:
        raise HTTPException(status_code=400, detail="Solo se permiten archivos Excel (.xlsx o .xlsm).")

    contenido = await archivo.read()
    if not contenido:
        raise HTTPException(status_code=400, detail="El archivo está vacío.")
    if len(contenido) > _MAX_EXCEL_BYTES:
        raise HTTPException(status_code=413, detail="El archivo supera el límite máximo de 100 MB.")

    carpeta_solicitada = (carpeta_destino or "").strip()
    carpeta_final: str | None = None
    auto_detectado = False

    if carpeta_solicitada and carpeta_solicitada.upper() != "AUTO":
        carpeta_canon = rutas_bronce._resolver_carpeta_canonica(carpeta_solicitada)
        if not carpeta_canon:
            raise HTTPException(status_code=400, detail=f"Carpeta destino no válida: '{carpeta_solicitada}'.")
        carpeta_final = carpeta_canon
    else:
        auto_detectado = True
        carpeta_final = rutas_bronce._inferir_carpeta_por_archivo(nombre)
        if not carpeta_final:
            # Escribir temporalmente para leer encabezados con calamine/openpyxl
            with tempfile.NamedTemporaryFile(suffix=Path(nombre).suffix, delete=False) as tmp:
                tmp.write(contenido)
                tmp_path = Path(tmp.name)
            try:
                carpeta_final = rutas_bronce._inferir_carpeta_por_encabezados(tmp_path)
            finally:
                tmp_path.unlink(missing_ok=True)

    raiz_entrada = rutas_bronce.obtener_carpeta_entrada()
    dir_destino = (raiz_entrada / carpeta_final) if carpeta_final else raiz_entrada
    dir_destino.mkdir(parents=True, exist_ok=True)
    ruta_final = dir_destino / nombre

    if ruta_final.exists() and not sobreescribir:
        raise HTTPException(
            status_code=409,
            detail=f"El archivo '{nombre}' ya existe en '{carpeta_final or 'entrada'}'. Activa sobreescribir para reemplazarlo.",
        )

    ruta_final.write_bytes(contenido)
    # Limpiar marca de procesado previa para que el próximo ETL lo ingeste
    rutas_bronce._ruta_marca_archivo(ruta_final).unlink(missing_ok=True)

    carpeta_reportada = carpeta_final or "raiz"
    tabla_destino = rutas_bronce.RUTAS.get(carpeta_final, "") if carpeta_final else ""
    if auto_detectado and carpeta_final:
        mensaje = f"Auto-detectado como '{carpeta_final}' ({tabla_destino}) y listo para el próximo ETL."
    elif auto_detectado:
        mensaje = "Subido a la carpeta raíz de entrada (no se pudo inferir tabla automáticamente; revisa encabezados)."
    else:
        mensaje = f"Subido a '{carpeta_final}' ({tabla_destino}) y listo para el próximo ETL."

    if usuario is not None:
        await registrar_accion(
            nombre_usuario=usuario.nombre_usuario,
            accion="SUBIR_EXCEL_ETL",
            endpoint=str(request.url),
            request_id=obtener_request_id(request),
            ip_origen=obtener_ip_cliente(request),
            detalle=f"carpeta={carpeta_reportada} archivo={nombre} bytes={len(contenido)}",
        )

    return {
        "ok": True,
        "carpeta": carpeta_reportada,
        "nombre": nombre,
        "tamano_bytes": len(contenido),
        "mensaje": mensaje,
    }


@enrutador_ingesta.delete(
    "/excel/archivos",
    summary="Elimina un archivo Excel pendiente de la carpeta de entrada",
    dependencies=[Depends(require_rol("analista_mdm"))],
)
async def eliminar_archivo_excel(
    request: Request,
    carpeta: str = Query(...),
    nombre: str = Query(...),
    usuario: Annotated[UsuarioActual, Depends(obtener_usuario_actual)] = None,
) -> dict:
    nombre_limpio = _sanitizar_nombre_archivo(nombre)
    raiz_entrada = rutas_bronce.obtener_carpeta_entrada().resolve()

    candidatos: list[Path] = []
    if carpeta.strip().lower() == "raiz":
        candidatos.append(raiz_entrada / nombre_limpio)
    else:
        carpeta_canon = rutas_bronce._resolver_carpeta_canonica(carpeta)
        if not carpeta_canon:
            raise HTTPException(status_code=400, detail=f"Carpeta no válida: '{carpeta}'.")
        candidatos.append(raiz_entrada / carpeta_canon / nombre_limpio)
        candidatos.append(raiz_entrada / nombre_limpio)  # archivo suelto auto-clasificado

    objetivo: Path | None = None
    for cand in candidatos:
        resuelto = cand.resolve()
        if raiz_entrada in resuelto.parents and resuelto.is_file():
            objetivo = resuelto
            break

    if objetivo is None:
        raise HTTPException(status_code=404, detail=f"No se encontró '{nombre_limpio}' en entrada.")

    objetivo.unlink(missing_ok=True)
    rutas_bronce._ruta_marca_archivo(objetivo).unlink(missing_ok=True)

    if usuario is not None:
        await registrar_accion(
            nombre_usuario=usuario.nombre_usuario,
            accion="ELIMINAR_EXCEL_ETL",
            endpoint=str(request.url),
            request_id=obtener_request_id(request),
            ip_origen=obtener_ip_cliente(request),
            detalle=f"carpeta={carpeta} archivo={nombre_limpio}",
        )

    return {"ok": True, "mensaje": f"Archivo '{nombre_limpio}' eliminado de entrada."}
