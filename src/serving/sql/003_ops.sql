-- Operations tables: dead letters, runs, counters, data quality results, reason codes.
IF OBJECT_ID('ops.dlq_event', 'U') IS NULL
CREATE TABLE ops.dlq_event (
    dlq_id            BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_dlq_event PRIMARY KEY,
    reason_code       VARCHAR(40)   NOT NULL,
    reason_message    NVARCHAR(200) NULL,
    event_id          VARCHAR(64)   NULL,
    raw_payload       NVARCHAR(MAX) NULL,
    payload_truncated BIT NOT NULL CONSTRAINT df_dlq_truncated DEFAULT 0,
    kafka_partition   INT    NOT NULL,
    kafka_offset      BIGINT NOT NULL,
    received_ts       DATETIME2(3) NOT NULL,
    CONSTRAINT uq_dlq_source UNIQUE (kafka_partition, kafka_offset)
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_dlq_received' AND object_id = OBJECT_ID('ops.dlq_event'))
CREATE INDEX ix_dlq_received ON ops.dlq_event (received_ts) INCLUDE (reason_code);
GO
IF OBJECT_ID('ops.reason_code', 'U') IS NULL
CREATE TABLE ops.reason_code (
    reason_code   VARCHAR(40)   NOT NULL CONSTRAINT pk_reason_code PRIMARY KEY,
    check_order   INT           NULL,
    message       NVARCHAR(200) NOT NULL
);
GO
IF OBJECT_ID('ops.pipeline_run', 'U') IS NULL
CREATE TABLE ops.pipeline_run (
    run_id        BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_pipeline_run PRIMARY KEY,
    job_name      VARCHAR(60) NOT NULL,
    status        VARCHAR(20) NOT NULL,
    started_at    DATETIME2(3) NOT NULL,
    ended_at      DATETIME2(3) NULL,
    rows_in       BIGINT NULL,
    rows_out      BIGINT NULL,
    rows_rejected BIGINT NULL
);
GO
IF OBJECT_ID('ops.pipeline_metric', 'U') IS NULL
CREATE TABLE ops.pipeline_metric (
    metric_id    BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_pipeline_metric PRIMARY KEY,
    metric_ts    DATETIME2(3) NOT NULL,
    metric_name  VARCHAR(60)  NOT NULL,
    metric_value BIGINT       NOT NULL,
    dimension    VARCHAR(60)  NULL
);
GO
IF OBJECT_ID('ops.dq_result', 'U') IS NULL
CREATE TABLE ops.dq_result (
    dq_result_id        BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_dq_result PRIMARY KEY,
    suite_name          VARCHAR(80)  NOT NULL,
    target              VARCHAR(120) NOT NULL,
    success             BIT NOT NULL,
    failed_expectations INT NOT NULL,
    evaluated_expectations INT NOT NULL,
    evaluated_at        DATETIME2(3) NOT NULL
);
GO
