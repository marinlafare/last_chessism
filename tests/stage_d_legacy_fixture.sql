-- Minimal real historical table definitions from the verified PostgreSQL checkpoint.
-- No runtime compatibility schema; used only by the one-time import regression fixture.

CREATE SCHEMA chessism_archive;

CREATE TYPE public.account_role AS ENUM ('admin','user');

CREATE TABLE public.player (
    player_name character varying NOT NULL,
    name character varying,
    url character varying,
    title character varying,
    avatar character varying,
    followers integer,
    country character varying,
    location character varying,
    joined integer,
    status character varying,
    is_streamer boolean,
    twitch_url character varying,
    verified boolean,
    league character varying,
    deleted_at timestamp with time zone,
    timezone character varying(64),
    timezone_source character varying(32),
    id bigint NOT NULL
);

CREATE TABLE public.player_stats (
    last_updated timestamp with time zone DEFAULT now(),
    chess_rapid_last_rating integer,
    chess_rapid_best_rating integer,
    chess_rapid_games integer,
    chess_rapid_wins integer,
    chess_rapid_losses integer,
    chess_rapid_draws integer,
    chess_rapid_last_percentile double precision,
    chess_blitz_last_rating integer,
    chess_blitz_best_rating integer,
    chess_blitz_games integer,
    chess_blitz_wins integer,
    chess_blitz_losses integer,
    chess_blitz_draws integer,
    chess_blitz_last_percentile double precision,
    chess_bullet_last_rating integer,
    chess_bullet_best_rating integer,
    chess_bullet_games integer,
    chess_bullet_wins integer,
    chess_bullet_losses integer,
    chess_bullet_draws integer,
    chess_bullet_last_percentile double precision,
    fide integer,
    puzzle_rush_best_score integer,
    tactics_highest_rating integer,
    tactics_lowest_rating integer,
    player_id bigint NOT NULL
);

CREATE TABLE public.game_mode (
    id smallint NOT NULL,
    name character varying(16) NOT NULL
);

CREATE TABLE public.game (
    link bigint NOT NULL,
    year integer NOT NULL,
    month integer NOT NULL,
    day integer NOT NULL,
    hour integer NOT NULL,
    minute integer NOT NULL,
    second integer NOT NULL,
    white_elo integer NOT NULL,
    black_elo integer NOT NULL,
    white_result double precision NOT NULL,
    black_result double precision NOT NULL,
    white_str_result character varying NOT NULL,
    black_str_result character varying NOT NULL,
    time_control character varying NOT NULL,
    eco character varying NOT NULL,
    time_elapsed integer NOT NULL,
    n_moves integer NOT NULL,
    fens_done boolean NOT NULL,
    played_at timestamp with time zone,
    avg_elo double precision,
    fens_processing boolean NOT NULL,
    white_player_id bigint NOT NULL,
    black_player_id bigint NOT NULL,
    mode_id smallint
);

CREATE TABLE public.moves (
    link bigint NOT NULL,
    n_move integer NOT NULL,
    white_move character varying NOT NULL,
    black_move character varying NOT NULL,
    white_reaction_time double precision NOT NULL,
    black_reaction_time double precision NOT NULL,
    white_time_left double precision NOT NULL,
    black_time_left double precision NOT NULL
);

CREATE TABLE public.opening_sequence (
    id integer NOT NULL,
    opening text NOT NULL
);

CREATE TABLE public.game_opening (
    link bigint NOT NULL,
    n_moves integer NOT NULL,
    opening_id integer NOT NULL
);

CREATE TABLE public.months (
    id integer NOT NULL,
    year integer NOT NULL,
    month integer NOT NULL,
    n_games integer NOT NULL,
    player_id bigint NOT NULL
);

CREATE TABLE public.fen (
    fen character varying NOT NULL,
    n_games bigint NOT NULL,
    moves_counter character varying NOT NULL,
    next_moves character varying,
    score integer,
    wdl_win smallint,
    wdl_draw smallint,
    wdl_loss smallint,
    piece_count smallint,
    analysis_source character varying(32),
    tablebase_wdl smallint,
    tablebase_dtz integer,
    analyzed_at timestamp with time zone,
    fen_id bigint NOT NULL,
    CONSTRAINT compact_wdl_range CHECK ((((wdl_win IS NULL) OR ((wdl_win >= 0) AND (wdl_win <= 1000))) AND ((wdl_draw IS NULL) OR ((wdl_draw >= 0) AND (wdl_draw <= 1000))) AND ((wdl_loss IS NULL) OR ((wdl_loss >= 0) AND (wdl_loss <= 1000)))))
);

CREATE TABLE public.fen_continuation (
    id integer NOT NULL,
    fen_id bigint NOT NULL,
    rank integer NOT NULL,
    move character varying NOT NULL,
    score integer NOT NULL
);

CREATE TABLE public.game_fen_association (
    id integer NOT NULL,
    game_link bigint NOT NULL,
    fen_id bigint NOT NULL,
    n_move integer NOT NULL,
    is_white boolean NOT NULL
);

CREATE TABLE public.account (
    id character varying(36) NOT NULL,
    name character varying NOT NULL,
    email character varying NOT NULL,
    password_hash character varying NOT NULL,
    chess_com_nickname character varying,
    role public.account_role NOT NULL,
    is_active boolean NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    last_login_at timestamp with time zone
);

CREATE TABLE public.appearance_preset (
    id character varying(36) NOT NULL,
    name character varying(60) NOT NULL,
    name_key character varying(60) NOT NULL,
    schema_version integer NOT NULL,
    created_by character varying(36),
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.appearance_override (
    preset_id character varying(36) NOT NULL,
    scope character varying(48) NOT NULL,
    target character varying(64) NOT NULL,
    property character varying(32) NOT NULL,
    color_value character varying(9),
    number_value double precision,
    text_value character varying(64),
    CONSTRAINT appearance_override_check CHECK ((num_nonnulls(color_value, number_value, text_value) = 1))
);

CREATE TABLE public.appearance_setting (
    id integer NOT NULL,
    revision integer NOT NULL,
    active_preset_id character varying(36),
    CONSTRAINT appearance_setting_id_check CHECK ((id = 1))
);

CREATE TABLE public.matrix_definition (
    id character varying(36) NOT NULL,
    name character varying(100) NOT NULL,
    row_type character varying(32) NOT NULL,
    config json NOT NULL,
    created_by character varying(36),
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.algorithm_definition (
    id character varying(36) NOT NULL,
    name character varying(100) NOT NULL,
    matrix_definition_id character varying(36),
    config json NOT NULL,
    created_by character varying(36),
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE public.algorithm_run (
    id character varying(36) NOT NULL,
    definition_id character varying(36),
    name character varying(100) NOT NULL,
    config json NOT NULL,
    status character varying(16) NOT NULL,
    cancel_requested boolean NOT NULL,
    progress json NOT NULL,
    result json,
    error character varying(2000),
    created_by character varying(36),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    CONSTRAINT algorithm_run_status CHECK (((status)::text = ANY ((ARRAY['queued'::character varying, 'running'::character varying, 'complete'::character varying, 'failed'::character varying, 'cancelled'::character varying])::text[])))
);

CREATE TABLE public.coefficient_research_experiment (
    id character varying(36) NOT NULL,
    status character varying(16) NOT NULL,
    job_id character varying(64),
    created_by character varying(36),
    config json NOT NULL,
    dataset_summary json,
    result json,
    error character varying,
    decision character varying(32),
    decision_config json,
    decision_notes character varying,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    decided_at timestamp with time zone,
    CONSTRAINT coefficient_research_experiment_decision CHECK (((decision IS NULL) OR ((decision)::text = ANY ((ARRAY['keep_lichess'::character varying, 'alongside'::character varying, 'replace'::character varying])::text[])))),
    CONSTRAINT coefficient_research_experiment_status CHECK (((status)::text = ANY ((ARRAY['queued'::character varying, 'running'::character varying, 'complete'::character varying, 'failed'::character varying])::text[])))
);

CREATE TABLE public.opening_book_move (
    position_key text NOT NULL,
    move_uci text NOT NULL,
    result_position_key text NOT NULL,
    opening_labels jsonb NOT NULL,
    source_revision text NOT NULL,
    importer_version text NOT NULL,
    imported_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT opening_book_move_move_uci_check CHECK ((move_uci ~ '^[a-h][1-8][a-h][1-8][qrbn]?$'::text)),
    CONSTRAINT opening_book_move_opening_labels_check CHECK ((jsonb_typeof(opening_labels) = 'array'::text)),
    CONSTRAINT opening_book_move_source_revision_check CHECK ((source_revision ~ '^[0-9a-f]{40}$'::text))
);

CREATE TABLE public.no_moves_games (
    game_id bigint NOT NULL,
    played_at timestamp with time zone NOT NULL
);

CREATE TABLE public.relational_storage_release (
    version text NOT NULL,
    application_ready boolean DEFAULT false NOT NULL,
    rehearsal_only boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE chessism_archive.game (
    link bigint NOT NULL,
    white character varying NOT NULL,
    black character varying NOT NULL,
    year integer NOT NULL,
    month integer NOT NULL,
    day integer NOT NULL,
    hour integer NOT NULL,
    minute integer NOT NULL,
    second integer NOT NULL,
    white_elo integer NOT NULL,
    black_elo integer NOT NULL,
    white_result double precision NOT NULL,
    black_result double precision NOT NULL,
    white_str_result character varying NOT NULL,
    black_str_result character varying NOT NULL,
    time_control character varying NOT NULL,
    eco character varying NOT NULL,
    time_elapsed integer NOT NULL,
    n_moves integer NOT NULL,
    fens_done boolean NOT NULL,
    mode character varying(16),
    played_at timestamp with time zone,
    avg_elo double precision,
    fens_processing boolean NOT NULL,
    rules character varying(32) NOT NULL,
    initial_setup character varying(128)
);

CREATE TABLE chessism_archive.moves (
    link bigint NOT NULL,
    n_move integer NOT NULL,
    white_move character varying NOT NULL,
    black_move character varying NOT NULL,
    white_reaction_time double precision NOT NULL,
    black_reaction_time double precision NOT NULL,
    white_time_left double precision NOT NULL,
    black_time_left double precision NOT NULL
);
