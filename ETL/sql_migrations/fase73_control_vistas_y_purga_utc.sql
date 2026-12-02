-- =============================================================================
-- fase73_control_vistas_y_purga_utc.sql
-- =============================================================================
-- Alinea las vistas operativas y el procedimiento de purga de Control.* al
-- reloj único UTC (SYSUTCDATETIME()) adoptado en Fases 1–3 del runner.
--
-- Objetos actualizados (sin alterar contratos ni columnas):
--   - Control.vw_Corridas_Activas
--   - Control.vw_Cola_Comandos
--   - Control.sp_Purgar_Historial_Control
--
-- 100% idempotente (CREATE OR ALTER).
-- =============================================================================

SET NOCOUNT ON;
GO

-- ── 1. Control.vw_Corridas_Activas (SYSUTCDATETIME) ───────────────────────────
DECLARE @col_nombre_archivo SYSNAME =
    CASE
        WHEN COL_LENGTH('Auditoria.Log_Carga', 'Nombre_Archivo_Fuente') IS NOT NULL THEN 'Nombre_Archivo_Fuente'
        WHEN COL_LENGTH('Auditoria.Log_Carga', 'Nombre_Archivo') IS NOT NULL THEN 'Nombre_Archivo'
        ELSE NULL
    END;

DECLARE @col_estado_proceso SYSNAME =
    CASE
        WHEN COL_LENGTH('Auditoria.Log_Carga', 'Estado_Proceso') IS NOT NULL THEN 'Estado_Proceso'
        WHEN COL_LENGTH('Auditoria.Log_Carga', 'Estado') IS NOT NULL THEN 'Estado'
        ELSE NULL
    END;

IF @col_nombre_archivo IS NOT NULL AND @col_estado_proceso IS NOT NULL
BEGIN
    DECLARE @sql_vw_corridas_activas NVARCHAR(MAX) = N'
    CREATE OR ALTER VIEW Control.vw_Corridas_Activas
    AS
    SELECT
        c.ID_Corrida,
        c.Iniciado_Por,
        c.Comentario,
        c.Estado,
        c.Intento_Numero,
        c.Max_Reintentos,
        c.Fecha_Solicitud,
        c.Fecha_Inicio,
        c.Heartbeat_Ultimo,
        c.Timeout_Segundos,
        c.PID_Runner,
        DATEDIFF(SECOND, c.Fecha_Solicitud, SYSUTCDATETIME()) AS Segundos_Desde_Solicitud,
        CASE
            WHEN c.Heartbeat_Ultimo IS NULL THEN NULL
            ELSE DATEDIFF(SECOND, c.Heartbeat_Ultimo, SYSUTCDATETIME())
        END AS Segundos_Desde_Heartbeat,
        l.' + QUOTENAME(@col_nombre_archivo) + N' AS Nombre_Ejecucion_Auditoria,
        l.Tabla_Destino,
        l.' + QUOTENAME(@col_estado_proceso) + N' AS Estado_Auditoria
    FROM Control.Corrida c
    LEFT JOIN Auditoria.Log_Carga l
        ON l.ID_Log_Carga = c.ID_Log_Auditoria
    WHERE c.Estado IN (''PENDIENTE'', ''EJECUTANDO'');';

    EXEC sp_executesql @sql_vw_corridas_activas;
    PRINT 'Vista Control.vw_Corridas_Activas actualizada a SYSUTCDATETIME().';
END
GO

-- ── 2. Control.vw_Cola_Comandos (SYSUTCDATETIME) ──────────────────────────────
CREATE OR ALTER VIEW Control.vw_Cola_Comandos
AS
SELECT
    cmd.ID_Comando,
    cmd.ID_Corrida,
    cmd.Tipo_Comando,
    cmd.Iniciado_Por,
    cmd.Estado_Cmd,
    cmd.Fecha_Comando,
    cmd.Fecha_Proceso,
    cmd.Timeout_Seg,
    DATEDIFF(SECOND, cmd.Fecha_Comando, SYSUTCDATETIME()) AS Segundos_En_Cola,
    c.Estado AS Estado_Corrida,
    c.Heartbeat_Ultimo,
    CASE
        WHEN c.Heartbeat_Ultimo IS NULL THEN NULL
        ELSE DATEDIFF(SECOND, c.Heartbeat_Ultimo, SYSUTCDATETIME())
    END AS Segundos_Desde_Heartbeat
FROM Control.Comando_Ejecucion cmd
LEFT JOIN Control.Corrida c
    ON c.ID_Corrida = cmd.ID_Corrida;
GO

PRINT 'Vista Control.vw_Cola_Comandos actualizada a SYSUTCDATETIME().';
GO

-- ── 3. Control.sp_Purgar_Historial_Control (SYSUTCDATETIME) ───────────────────
CREATE OR ALTER PROCEDURE Control.sp_Purgar_Historial_Control
    @Dias_Eventos INT = 90,
    @Dias_Comandos INT = 180,
    @Dias_Corridas INT = 365
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @ahora DATETIME2(0) = SYSUTCDATETIME();
    DECLARE @corte_eventos DATETIME2(0) = DATEADD(DAY, -@Dias_Eventos, @ahora);
    DECLARE @corte_comandos DATETIME2(0) = DATEADD(DAY, -@Dias_Comandos, @ahora);
    DECLARE @corte_corridas DATETIME2(0) = DATEADD(DAY, -@Dias_Corridas, @ahora);

    DECLARE @eventos_eliminados INT = 0;
    DECLARE @comandos_eliminados INT = 0;
    DECLARE @pasos_eliminados INT = 0;
    DECLARE @corridas_eliminadas INT = 0;

    DECLARE @corridas_cerradas TABLE (
        ID_Corrida VARCHAR(36) PRIMARY KEY
    );

    INSERT INTO @corridas_cerradas (ID_Corrida)
    SELECT ID_Corrida
    FROM Control.Corrida
    WHERE Estado IN ('OK', 'ERROR', 'CANCELADO', 'TIMEOUT')
      AND COALESCE(Fecha_Fin, Fecha_Solicitud) < @corte_corridas;

    BEGIN TRANSACTION;

    DELETE ce
    FROM Control.Corrida_Evento ce
    INNER JOIN Control.Corrida c
        ON c.ID_Corrida = ce.ID_Corrida
    WHERE c.Estado IN ('OK', 'ERROR', 'CANCELADO', 'TIMEOUT')
      AND ce.Fecha_Evento < @corte_eventos
      AND c.ID_Corrida NOT IN (SELECT ID_Corrida FROM @corridas_cerradas);
    SET @eventos_eliminados += @@ROWCOUNT;

    DELETE cmd
    FROM Control.Comando_Ejecucion cmd
    LEFT JOIN Control.Corrida c
        ON c.ID_Corrida = cmd.ID_Corrida
    WHERE cmd.Estado_Cmd IN ('PROCESADO', 'ERROR_COLA')
      AND COALESCE(cmd.Fecha_Proceso, cmd.Fecha_Comando) < @corte_comandos
      AND ISNULL(c.Estado, 'OK') NOT IN ('PENDIENTE', 'EJECUTANDO');
    SET @comandos_eliminados += @@ROWCOUNT;

    DELETE ce
    FROM Control.Corrida_Evento ce
    WHERE ce.ID_Corrida IN (SELECT ID_Corrida FROM @corridas_cerradas);
    SET @eventos_eliminados += @@ROWCOUNT;

    DELETE cp
    FROM Control.Corrida_Paso cp
    WHERE cp.ID_Corrida IN (SELECT ID_Corrida FROM @corridas_cerradas);
    SET @pasos_eliminados += @@ROWCOUNT;

    DELETE cmd
    FROM Control.Comando_Ejecucion cmd
    WHERE cmd.ID_Corrida IN (SELECT ID_Corrida FROM @corridas_cerradas);
    SET @comandos_eliminados += @@ROWCOUNT;

    DELETE c
    FROM Control.Corrida c
    WHERE c.ID_Corrida IN (SELECT ID_Corrida FROM @corridas_cerradas);
    SET @corridas_eliminadas += @@ROWCOUNT;

    COMMIT TRANSACTION;

    SELECT
        @eventos_eliminados AS Eventos_Eliminados,
        @comandos_eliminados AS Comandos_Eliminados,
        @pasos_eliminados AS Pasos_Eliminados,
        @corridas_eliminadas AS Corridas_Eliminadas,
        @corte_eventos AS Corte_Eventos,
        @corte_comandos AS Corte_Comandos,
        @corte_corridas AS Corte_Corridas;
END;
GO

PRINT 'fase73_control_vistas_y_purga_utc.sql aplicado correctamente.';
GO
