-- Result of every batch job run by Airflow (or by hand) through scripts/run_batch_job.py: one row per run.
IF OBJECT_ID('ops.batch_job_run', 'U') IS NULL
CREATE TABLE ops.batch_job_run (
    batch_job_run_id BIGINT IDENTITY(1,1) NOT NULL CONSTRAINT pk_batch_job_run PRIMARY KEY,
    job_name         VARCHAR(60)   NOT NULL,
    run_id           VARCHAR(120)  NULL,
    started_at       DATETIME2(3)  NOT NULL,
    ended_at         DATETIME2(3)  NOT NULL,
    duration_seconds DECIMAL(9,2)  NOT NULL,
    status           VARCHAR(10)   NOT NULL,
    exit_code        INT           NOT NULL,
    summary          NVARCHAR(400) NULL
);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_batch_job_run_time' AND object_id = OBJECT_ID('ops.batch_job_run'))
CREATE INDEX ix_batch_job_run_time ON ops.batch_job_run (job_name, started_at);
GO
