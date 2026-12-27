-- One row per server and window. The primary key makes repeated writes safe.
CREATE TABLE window_metrics (
    server_id      text        NOT NULL,
    window_start   timestamptz NOT NULL,
    window_end     timestamptz NOT NULL,
    avg_cpu        double precision,
    avg_mem        double precision,
    max_net_in     double precision,
    max_disk_io    double precision,
    net_high_readings  integer,
    disk_high_readings integer,
    cpu_mem_alert  text        NOT NULL,
    net_disk_alert text        NOT NULL,
    written_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (server_id, window_start)
);

CREATE INDEX window_metrics_by_time ON window_metrics (window_end);

CREATE VIEW alerts AS
SELECT * FROM window_metrics
WHERE cpu_mem_alert <> 'Normal' OR net_disk_alert <> 'Normal';

-- The dashboard can read results but not change them.
CREATE ROLE grafana_reader LOGIN PASSWORD 'grafana_reader';
GRANT SELECT ON window_metrics, alerts TO grafana_reader;
