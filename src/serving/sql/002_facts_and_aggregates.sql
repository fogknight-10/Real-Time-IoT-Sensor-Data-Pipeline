-- Fact table and 1-minute aggregate tables.
IF OBJECT_ID('dw.fact_sensor_reading', 'U') IS NULL
CREATE TABLE dw.fact_sensor_reading (
    event_id        UNIQUEIDENTIFIER NOT NULL CONSTRAINT pk_fact_sensor_reading PRIMARY KEY,
    device_key      INT NOT NULL CONSTRAINT fk_fact_device REFERENCES dw.dim_device (device_key),
    site_key        INT NOT NULL CONSTRAINT fk_fact_site REFERENCES dw.dim_site (site_key),
    sensor_type_key INT NOT NULL CONSTRAINT fk_fact_sensor REFERENCES dw.dim_sensor_type (sensor_type_key),
    event_ts        DATETIME2(3) NOT NULL,
    ingest_ts       DATETIME2(3) NOT NULL,
    served_ts       DATETIME2(3) NOT NULL CONSTRAINT df_fact_served_ts DEFAULT SYSUTCDATETIME(),
    value           DECIMAL(12,3) NOT NULL,
    is_late         BIT NOT NULL CONSTRAINT df_fact_is_late DEFAULT 0
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_served_ts' AND object_id = OBJECT_ID('dw.fact_sensor_reading'))
CREATE INDEX ix_fact_served_ts ON dw.fact_sensor_reading (served_ts) INCLUDE (site_key, device_key, ingest_ts);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_fact_site_event' AND object_id = OBJECT_ID('dw.fact_sensor_reading'))
CREATE INDEX ix_fact_site_event ON dw.fact_sensor_reading (site_key, sensor_type_key, event_ts) INCLUDE (value);
GO
IF OBJECT_ID('dw.agg_sensor_1min_site', 'U') IS NULL
CREATE TABLE dw.agg_sensor_1min_site (
    window_start      DATETIME2(0) NOT NULL,
    site_key          INT NOT NULL CONSTRAINT fk_agg_site_site REFERENCES dw.dim_site (site_key),
    sensor_type_key   INT NOT NULL CONSTRAINT fk_agg_site_sensor REFERENCES dw.dim_sensor_type (sensor_type_key),
    window_end        DATETIME2(0) NOT NULL,
    reading_count     INT NOT NULL,
    sum_value         DECIMAL(18,3) NOT NULL,
    min_value         DECIMAL(12,3) NOT NULL,
    max_value         DECIMAL(12,3) NOT NULL,
    avg_value         AS CAST(sum_value / NULLIF(reading_count, 0) AS DECIMAL(12,3)),
    last_corrected_at DATETIME2(3) NULL,
    CONSTRAINT pk_agg_sensor_1min_site PRIMARY KEY (window_start, site_key, sensor_type_key)
);
GO
IF OBJECT_ID('dw.agg_sensor_1min_device', 'U') IS NULL
CREATE TABLE dw.agg_sensor_1min_device (
    window_start      DATETIME2(0) NOT NULL,
    device_key        INT NOT NULL CONSTRAINT fk_agg_device_device REFERENCES dw.dim_device (device_key),
    window_end        DATETIME2(0) NOT NULL,
    reading_count     INT NOT NULL,
    sum_value         DECIMAL(18,3) NOT NULL,
    min_value         DECIMAL(12,3) NOT NULL,
    max_value         DECIMAL(12,3) NOT NULL,
    avg_value         AS CAST(sum_value / NULLIF(reading_count, 0) AS DECIMAL(12,3)),
    last_corrected_at DATETIME2(3) NULL,
    CONSTRAINT pk_agg_sensor_1min_device PRIMARY KEY (window_start, device_key)
);
GO
