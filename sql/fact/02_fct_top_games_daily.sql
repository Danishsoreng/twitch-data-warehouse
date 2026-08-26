-- fct_top_games_daily: per game, per extraction day — aggregate viewer counts
-- from that day's stream snapshots. Grain: (game_id, snapshot_date)

CREATE OR REPLACE TABLE fct_top_games_daily AS
SELECT
    game_id,
    game_name,
    CAST(extracted_at AS DATE) AS snapshot_date,
    COUNT(DISTINCT stream_id)  AS live_stream_count,
    SUM(viewer_count)          AS total_viewers,
    AVG(viewer_count)          AS avg_viewers_per_stream,
    MAX(viewer_count)          AS max_viewer_stream
FROM fct_stream_snapshots
GROUP BY game_id, game_name, CAST(extracted_at AS DATE)
ORDER BY snapshot_date DESC, total_viewers DESC;
