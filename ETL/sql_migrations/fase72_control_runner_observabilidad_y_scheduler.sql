-- =============================================================================
-- fase72_control_runner_observabilidad_y_scheduler.sql
-- =============================================================================
-- Endurecimiento operativo del Control Plane ETL (Fases 2 y 3):
--   1. Control.Runner_Heartbeat  — liveness real del worker runner (cada 15s)
--   2. Control.Corrida_Paso      — columnas Filas_Procesadas y Filas_Rechazadas
--   3. Control.Programacion_ETL  — Task Scheduler integrado gestionable desde UI
--
-- Reglas de diseño:
--   - 100% idempotente (seguro re-ejecutar).
--   - Reloj único UTC con SYSUTCDATETIME() en todos los defaults operativos.
--   - Sin FKs rígidas hacia Control.Corrida para no bloquear
--     Control.sp_Purgar_Historial_Control.
-- =============================================================================

SET NOCOUNT ON;
GO

-- ── 1. Control.Runner_Heartbeat ───────────────────────────────────────────────
IF OBJECT_ID(N'Control.Runner_Heartbeat', N'U') IS NULL
BEGIN
    CREATE TABLE Control.Runner_Heartbeat (
        Runner_ID            VARCHAR(100)  NOT NULL,
        Hostname             VARCHAR(100)  NOT NULL,
        PID                  INT           NOT NULL,
        Estado_Worker        VARCHAR(20)   NOT NULL
            CONSTRAINT CHK_Runner_Heartbeat_Estado CHECK (
                Estado_Worker IN ('IDLE', 'EJECUTANDO', 'DETENIDO')
            ),
        ID_Corrida_Activa    VARCHAR(36)       NULL,
        Fecha_Inicio_UTC     DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
        Ultimo_Heartbeat_UTC DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),

        CONSTRAINT PK_Runner_Heartbeat PRIMARY KEY (Runner_ID)
    );
    PRINT 'Tabla Control.Runner_Heartbeat creada.';
END
GO

-- ── 2. Control.Corrida_Paso: métricas de filas ────────────────────────────────
IF COL_LENGTH(N'Control.Corrida_Paso', N'Filas_Procesadas') IS NULL
BEGIN
    ALTER TABLE Control.Corrida_Paso
        ADD Filas_Procesadas INT NOT NULL
            CONSTRAINT DF_Corrida_Paso_Filas_Procesadas DEFAULT (0) WITH VALUES;
    PRINT 'Columna Control.Corrida_Paso.Filas_Procesadas agregada.';
END
GO

IF COL_LENGTH(N'Control.Corrida_Paso', N'Filas_Rechazadas') IS NULL
BEGIN
    ALTER TABLE Control.Corrida_Paso
        ADD Filas_Rechazadas INT NOT NULL
            CONSTRAINT DF_Corrida_Paso_Filas_Rechazadas DEFAULT (0) WITH VALUES;
    PRINT 'Columna Control.Corrida_Paso.Filas_Rechazadas agregada.';
END
GO

-- ── 3. Control.Programacion_ETL ───────────────────────────────────────────────
IF OBJECT_ID(N'Control.Programacion_ETL', N'U') IS NULL
BEGIN
    CREATE TABLE Control.Programacion_ETL (
        ID_Programacion       INT IDENTITY(1,1) NOT NULL,
        Nombre                VARCHAR(120)      NOT NULL,
        Descripcion           VARCHAR(300)          NULL,
        Activo                BIT               NOT NULL CONSTRAINT DF_Prog_Activo DEFAULT (1),
        Tipo_Frecuencia       VARCHAR(20)       NOT NULL
            CONSTRAINT CHK_Prog_Tipo_Frecuencia CHECK (
                Tipo_Frecuencia IN ('DIARIO', 'SEMANAL', 'INTERVALO_HORAS')
            ),
        Zona_Horaria          VARCHAR(50)       NOT NULL CONSTRAINT DF_Prog_Zona DEFAULT ('America/Lima'),
        Hora_Ejecucion        VARCHAR(5)            NULL,   -- 'HH:MM' en Zona_Horaria (DIARIO/SEMANAL)
        Dias_Semana           VARCHAR(40)           NULL,   -- 'LUN,MAR,MIE,JUE,VIE' (SEMANAL)
        Intervalo_Horas       INT                   NULL,   -- >= 1 (INTERVALO_HORAS)
        Modo_Ejecucion        VARCHAR(20)       NOT NULL CONSTRAINT DF_Prog_Modo DEFAULT ('completo')
            CONSTRAINT CHK_Prog_Modo_Ejecucion CHECK (
                Modo_Ejecucion IN ('completo', 'facts')
            ),
        Facts_JSON            NVARCHAR(MAX)         NULL,   -- JSON array de facts si Modo_Ejecucion='facts'
        Incluir_Dependencias  BIT               NOT NULL CONSTRAINT DF_Prog_IncDep DEFAULT (1),
        Refrescar_Gold        BIT               NOT NULL CONSTRAINT DF_Prog_RefGold DEFAULT (1),
        Forzar_Relectura      BIT               NOT NULL CONSTRAINT DF_Prog_Forzar DEFAULT (0),
        Max_Reintentos        INT               NOT NULL CONSTRAINT DF_Prog_MaxRet DEFAULT (1),
        Timeout_Seg           INT               NOT NULL CONSTRAINT DF_Prog_Timeout DEFAULT (3600),
        Evitar_Solapamiento   BIT               NOT NULL CONSTRAINT DF_Prog_NoOverlap DEFAULT (1),
        Ultima_Ejecucion_UTC  DATETIME2(0)          NULL,
        Proxima_Ejecucion_UTC DATETIME2(0)          NULL,
        Ultima_Corrida_ID     VARCHAR(36)           NULL,   -- sin FK para no bloquear sp_Purgar_Historial_Control
        Ultimo_Estado         VARCHAR(30)           NULL,   -- ENCOLADO | OMITIDO_SOLAPAMIENTO | OMITIDO_VENCIDO | MANUAL
        Creado_Por            VARCHAR(100)      NOT NULL,
        Actualizado_Por       VARCHAR(100)      NOT NULL,
        Creado_En_UTC         DATETIME2(0)      NOT NULL CONSTRAINT DF_Prog_Creado DEFAULT (SYSUTCDATETIME()),
        Actualizado_En_UTC    DATETIME2(0)      NOT NULL CONSTRAINT DF_Prog_Actualizado DEFAULT (SYSUTCDATETIME()),

        CONSTRAINT PK_Programacion_ETL PRIMARY KEY (ID_Programacion)
    );
    PRINT 'Tabla Control.Programacion_ETL creada.';
END
GO

IF NOT EXISTS (
    SELECT 1 FROM sys.indexes
    WHERE name = N'IX_Programacion_ETL_Activas_Proxima'
      AND object_id = OBJECT_ID(N'Control.Programacion_ETL')
)
BEGIN
    CREATE INDEX IX_Programacion_ETL_Activas_Proxima
        ON Control.Programacion_ETL (Activo, Proxima_Ejecucion_UTC ASC)
        WHERE Activo = 1;
    PRINT 'Índice IX_Programacion_ETL_Activas_Proxima creado.';
END
GO
