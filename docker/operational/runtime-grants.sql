-- Apply only after authorization, as the owner of the operational candidate.
-- New identities start NOLOGIN. Existing roles cause an error, never an overwrite.
BEGIN;
CREATE ROLE chessism_api NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOINHERIT NOREPLICATION NOBYPASSRLS;
CREATE ROLE chessism_worker NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE
    NOINHERIT NOREPLICATION NOBYPASSRLS;
DO $$ BEGIN
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO chessism_api,chessism_worker',current_database());
    EXECUTE format('GRANT TEMPORARY ON DATABASE %I TO chessism_worker',current_database());
END $$;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT USAGE ON SCHEMA public,graph_sync,graph_map TO chessism_api,chessism_worker;
GRANT SELECT ON ALL TABLES IN SCHEMA public,graph_sync,graph_map TO chessism_api,chessism_worker;
REVOKE SELECT ON public.account,public.auth_session,public.export_client FROM chessism_worker;

-- No account INSERT, role/password changes, account activation or account deletion.
GRANT UPDATE(last_login_at,updated_at) ON public.account TO chessism_api;
GRANT INSERT,UPDATE ON public.auth_session TO chessism_api;
GRANT INSERT,UPDATE,DELETE ON public.appearance_preset,public.appearance_override,
    public.appearance_setting TO chessism_api;
GRANT INSERT ON public.analysis_time TO chessism_api;
GRANT INSERT,UPDATE ON public.ingestion_pipeline_run,public.ingestion_pipeline_stage_timing TO chessism_api;
GRANT USAGE,SELECT ON SEQUENCE public.analysis_time_id_seq,
    public.ingestion_pipeline_stage_timing_id_seq TO chessism_api;

-- Local ingestion/analysis and their mandatory projection/recovery triggers.
GRANT INSERT,UPDATE,DELETE ON
    public.player,public.player_stats,public.game_mode,public.game,public.moves,
    public.opening_sequence,public.game_opening,public.months,public.fen,
    public.game_fen_association,public.fen_continuation,
    public.analysis_time,public.ingestion_pipeline_run,public.ingestion_pipeline_stage_timing,
    public.game_analysis_coverage,public.game_player_engine_summary,
    public.main_character_mode_summary,public.database_summary,public.fen_pipeline_summary,
    public.scored_rating_summary,public.scored_position_summary,public.fen_summary_refresh,
    public.home_summary_source,public.home_titled_summary,
    public.player_analytics_state,public.player_analytics_dirty,
    public.player_analytics_partition,public.player_analytics_snapshot,
    public.player_stockfish_state,public.player_stockfish_dirty,
    public.canonical_blunder_dirty,public.cuda_summary_pending,
    public.player_salience_pending_game,public.player_salience_summary,public.cuda_salience_state,
    public.fen_appearance_summary,public.fen_appearance_bin,public.fen_commonness_summary,
    public.fen_commonness_position,public.player_position_frequency,public.player_fen_frequency
    TO chessism_worker;
GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA public TO chessism_worker;
-- Existing FOR SHARE control lock, without permission to toggle CUDA processing.
GRANT UPDATE(id) ON public.cuda_summary_control TO chessism_worker;
-- No schema ownership, TRUNCATE, graph/cloud writes, research publication or role memberships.
COMMIT;
