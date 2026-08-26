-- fct_stream_snapshots: one row per stream observation, ready for BI tools.
-- Grain: (stream_id, extracted_at)

CREATE OR REPLACE TABLE fct_stream_snapshots AS
SELECT
    s.stream_id,
    s.user_id,
    s.user_name,
    s.game_id,
    s.game_name,
    s.title,
    s.viewer_count,
    s.started_at,
    s.language,
    s.is_mature,
    s.extracted_at,
    DATE_DIFF('minute', s.started_at, s.extracted_at) AS minutes_live_at_snapshot
FROM stg_streams s
WHERE s.stream_id IS NOT NULL;
