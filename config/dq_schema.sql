-- =============================================================================
-- Data Quality Results Schema — Azure Synapse Analytics
-- Run once to provision the DQ tracking table and views.
-- =============================================================================

-- Results table: one row per checkpoint run per dataset
CREATE TABLE dbo.dq_results (
    id                       BIGINT IDENTITY(1,1) NOT NULL,
    run_id                   NVARCHAR(100)        NOT NULL,
    dataset                  NVARCHAR(200)        NOT NULL,
    suite_name               NVARCHAR(200)        NOT NULL,
    run_time                 DATETIME2            NOT NULL DEFAULT GETDATE(),
    success                  BIT                  NOT NULL,
    evaluated_expectations   INT                  NOT NULL DEFAULT 0,
    successful_expectations  INT                  NOT NULL DEFAULT 0,
    failed_expectations      INT                  NOT NULL DEFAULT 0,
    success_pct              DECIMAL(5, 2)        NOT NULL DEFAULT 0.0,
    failed_checks_json       NVARCHAR(MAX)        NULL,     -- JSON array of failed check details
    created_at               DATETIME2            NOT NULL DEFAULT GETDATE(),

    CONSTRAINT PK_dq_results PRIMARY KEY NONCLUSTERED (id)
)
WITH (
    DISTRIBUTION = HASH(dataset),
    CLUSTERED COLUMNSTORE INDEX
);

-- Index for time-range queries (trend dashboards)
CREATE INDEX IX_dq_results_run_time ON dbo.dq_results (run_time, dataset);


-- =============================================================================
-- Views
-- =============================================================================

-- Latest result per dataset (used by reporting dashboard)
CREATE OR ALTER VIEW dbo.vw_dq_latest AS
SELECT
    dataset,
    run_id,
    run_time,
    success,
    evaluated_expectations,
    successful_expectations,
    failed_expectations,
    success_pct,
    failed_checks_json
FROM (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY dataset ORDER BY run_time DESC) AS rn
    FROM dbo.dq_results
) ranked
WHERE rn = 1;
GO

-- 30-day trend per dataset
CREATE OR ALTER VIEW dbo.vw_dq_trend_30d AS
SELECT
    dataset,
    CAST(run_time AS DATE)                                      AS check_date,
    COUNT(*)                                                     AS total_runs,
    SUM(CASE WHEN success = 1 THEN 1 ELSE 0 END)                AS passed_runs,
    CAST(AVG(success_pct) AS DECIMAL(5,2))                      AS avg_success_pct,
    CAST(AVG(CAST(failed_expectations AS FLOAT)) AS DECIMAL(8,2)) AS avg_failed_expectations,
    MIN(success_pct)                                             AS worst_success_pct
FROM dbo.dq_results
WHERE run_time >= DATEADD(DAY, -30, GETDATE())
GROUP BY dataset, CAST(run_time AS DATE);
GO

-- Alert view: datasets that failed in the last 24h
CREATE OR ALTER VIEW dbo.vw_dq_recent_failures AS
SELECT
    dataset,
    run_id,
    run_time,
    failed_expectations,
    success_pct,
    failed_checks_json
FROM dbo.dq_results
WHERE success = 0
  AND run_time >= DATEADD(HOUR, -24, GETDATE())
ORDER BY run_time DESC
OFFSET 0 ROWS;
GO
