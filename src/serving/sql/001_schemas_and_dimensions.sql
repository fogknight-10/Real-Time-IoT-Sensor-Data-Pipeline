-- Schemas and dimension tables. Safe to run again: every object is created only if it is missing.
IF SCHEMA_ID('dw') IS NULL EXEC('CREATE SCHEMA dw');
GO
IF SCHEMA_ID('ops') IS NULL EXEC('CREATE SCHEMA ops');
GO
IF OBJECT_ID('dw.dim_site', 'U') IS NULL
CREATE TABLE dw.dim_site (
    site_key   INT IDENTITY(1,1) NOT NULL CONSTRAINT pk_dim_site PRIMARY KEY,
    site_id    VARCHAR(20)   NOT NULL CONSTRAINT uq_dim_site_id UNIQUE,
    site_name  NVARCHAR(100) NOT NULL,
    region     NVARCHAR(50)  NOT NULL
);
GO
IF OBJECT_ID('dw.dim_sensor_type', 'U') IS NULL
CREATE TABLE dw.dim_sensor_type (
    sensor_type_key INT IDENTITY(1,1) NOT NULL CONSTRAINT pk_dim_sensor_type PRIMARY KEY,
    sensor_type     VARCHAR(20)   NOT NULL CONSTRAINT uq_dim_sensor_type UNIQUE,
    code            CHAR(1)       NOT NULL CONSTRAINT uq_dim_sensor_code UNIQUE,
    unit            NVARCHAR(10)  NOT NULL,
    min_value       DECIMAL(12,3) NOT NULL,
    max_value       DECIMAL(12,3) NOT NULL
);
GO
IF OBJECT_ID('dw.dim_device', 'U') IS NULL
CREATE TABLE dw.dim_device (
    device_key      INT IDENTITY(1,1) NOT NULL CONSTRAINT pk_dim_device PRIMARY KEY,
    device_id       VARCHAR(20) NOT NULL CONSTRAINT uq_dim_device_id UNIQUE,
    site_key        INT NOT NULL CONSTRAINT fk_dim_device_site REFERENCES dw.dim_site (site_key),
    sensor_type_key INT NOT NULL CONSTRAINT fk_dim_device_sensor REFERENCES dw.dim_sensor_type (sensor_type_key),
    status          VARCHAR(10) NOT NULL CONSTRAINT ck_dim_device_status CHECK (status IN ('active', 'retired')),
    registered_at   DATETIME2(0) NOT NULL
);
GO
