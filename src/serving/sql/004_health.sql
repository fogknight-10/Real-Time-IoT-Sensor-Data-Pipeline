-- Component health checks written by the monitor (scripts/monitor.py): one row per component per check.
IF OBJECT_ID('ops.health_check', 'U') IS NULL
CREATE TABLE ops.health_check (
    check_id   BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_health_check PRIMARY KEY,
    checked_at DATETIME2(3) NOT NULL CONSTRAINT df_health_checked DEFAULT SYSUTCDATETIME(),
    component  VARCHAR(40)  NOT NULL,
    ok         BIT          NOT NULL,
    detail     NVARCHAR(200) NULL
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_health_component_time' AND object_id = OBJECT_ID('ops.health_check'))
CREATE INDEX ix_health_component_time ON ops.health_check (component, checked_at) INCLUDE (ok);
GO
