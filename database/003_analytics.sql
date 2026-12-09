-- Analytical marts for the scheduled Airflow refresh.
-- A run replaces mart rows for data_cutoff. It does not append, so a repeat
-- cannot duplicate aggregates. Precision/recall/coverage are NULL when the
-- denominator is zero. Latency columns are processing_ms; e2e_avg_ms is
-- predicted_at - submitted_at and is a different interval.

CREATE TABLE IF NOT EXISTS etl_runs (
  run_id uuid PRIMARY KEY,
  data_cutoff timestamptz NOT NULL,
  started_at timestamptz NOT NULL,
  completed_at timestamptz,
  status text NOT NULL CHECK (status IN ('running', 'success', 'failed')),
  row_count integer CHECK (row_count IS NULL OR row_count >= 0),
  error_message text
);

CREATE INDEX IF NOT EXISTS etl_runs_success_idx
  ON etl_runs (completed_at DESC)
  WHERE status = 'success';

CREATE TABLE IF NOT EXISTS analytics_build (
  id boolean PRIMARY KEY DEFAULT TRUE CHECK (id),
  run_id uuid NOT NULL,
  data_cutoff timestamptz NOT NULL,
  rebuilt_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS mart_hourly_predictions (
  hour_utc timestamptz NOT NULL,
  model_version text NOT NULL,
  prediction_count integer NOT NULL CHECK (prediction_count > 0),
  flagged_count integer NOT NULL CHECK (flagged_count >= 0 AND flagged_count <= prediction_count),
  flagged_share double precision NOT NULL CHECK (flagged_share >= 0 AND flagged_share <= 1),
  latency_avg_ms double precision,
  latency_p50_ms double precision,
  latency_p95_ms double precision,
  e2e_avg_ms double precision,
  PRIMARY KEY (hour_utc, model_version)
);

CREATE TABLE IF NOT EXISTS mart_review_quality (
  period_start timestamptz NOT NULL,
  period_end timestamptz NOT NULL,
  model_version text NOT NULL,
  prediction_count integer NOT NULL CHECK (prediction_count > 0),
  labeled_count integer NOT NULL CHECK (labeled_count >= 0 AND labeled_count <= prediction_count),
  tp integer NOT NULL CHECK (tp >= 0),
  fp integer NOT NULL CHECK (fp >= 0),
  tn integer NOT NULL CHECK (tn >= 0),
  fn integer NOT NULL CHECK (fn >= 0),
  precision double precision CHECK (precision IS NULL OR (precision >= 0 AND precision <= 1)),
  recall double precision CHECK (recall IS NULL OR (recall >= 0 AND recall <= 1)),
  feedback_coverage double precision CHECK (
    feedback_coverage IS NULL OR (feedback_coverage >= 0 AND feedback_coverage <= 1)
  ),
  PRIMARY KEY (period_start, period_end, model_version),
  CHECK (period_end = period_start + interval '1 day'),
  CHECK (labeled_count = tp + fp + tn + fn)
);

CREATE TABLE IF NOT EXISTS mart_hourly_text_features (
  hour_utc timestamptz NOT NULL,
  model_version text NOT NULL,
  message_count integer NOT NULL CHECK (message_count > 0),
  avg_char_length double precision NOT NULL CHECK (avg_char_length >= 0),
  digit_share double precision CHECK (digit_share IS NULL OR (digit_share >= 0 AND digit_share <= 1)),
  url_like_count integer NOT NULL CHECK (url_like_count >= 0 AND url_like_count <= message_count),
  PRIMARY KEY (hour_utc, model_version)
);

CREATE TABLE IF NOT EXISTS mart_queue_snapshot (
  snapshot_at timestamptz PRIMARY KEY,
  queued_count integer NOT NULL CHECK (queued_count >= 0),
  failed_count integer NOT NULL CHECK (failed_count >= 0),
  completed_count integer NOT NULL CHECK (completed_count >= 0),
  oldest_queued_age_seconds double precision CHECK (oldest_queued_age_seconds IS NULL OR oldest_queued_age_seconds >= 0),
  unpublished_outbox_count integer NOT NULL CHECK (unpublished_outbox_count >= 0),
  oldest_unpublished_age_seconds double precision CHECK (
    oldest_unpublished_age_seconds IS NULL OR oldest_unpublished_age_seconds >= 0
  ),
  CHECK ((queued_count = 0) = (oldest_queued_age_seconds IS NULL)),
  CHECK ((unpublished_outbox_count = 0) = (oldest_unpublished_age_seconds IS NULL))
);

CREATE TABLE IF NOT EXISTS mart_hourly_predictions_staging (LIKE mart_hourly_predictions INCLUDING DEFAULTS);
CREATE TABLE IF NOT EXISTS mart_review_quality_staging (LIKE mart_review_quality INCLUDING DEFAULTS);
CREATE TABLE IF NOT EXISTS mart_hourly_text_features_staging (LIKE mart_hourly_text_features INCLUDING DEFAULTS);
CREATE TABLE IF NOT EXISTS mart_queue_snapshot_staging (LIKE mart_queue_snapshot INCLUDING DEFAULTS);

CREATE INDEX IF NOT EXISTS predictions_predicted_idx ON predictions (predicted_at);

COMMENT ON TABLE mart_hourly_predictions IS
  'UTC hour + model_version. flagged_share = spam predictions / predictions. latency_* is processing_ms; e2e_avg_ms is predicted_at - submitted_at in milliseconds.';
COMMENT ON TABLE mart_review_quality IS
  'UTC day + model_version by received feedback. precision/recall/coverage are NULL when the denominator is 0. Feedback updated after data_cutoff is excluded.';
COMMENT ON TABLE mart_hourly_text_features IS
  'Input features of scored messages: mean length, digit share, URL-like count. Not model training features.';
COMMENT ON TABLE mart_queue_snapshot IS
  'Operational queue at publish time, one row per data_cutoff. Replaced on repeat, not appended. Status can change after the cutoff; hourly and quality marts cannot.';

CREATE OR REPLACE FUNCTION analytics_source_violations(p_cutoff timestamptz)
RETURNS TABLE (check_name text, violation_count bigint)
LANGUAGE sql
STABLE
SET search_path = public
AS $$
  -- p_cutoff is accepted so every step has the same signature. Integrity is
  -- global: a corrupt row newer than the cutoff must still stop publication.
  SELECT 'completed_without_prediction', count(*)
  FROM requests r
  LEFT JOIN predictions p USING (request_id)
  WHERE r.status = 'completed' AND p.request_id IS NULL
  UNION ALL
  SELECT 'prediction_for_non_completed', count(*)
  FROM predictions p
  JOIN requests r USING (request_id)
  WHERE r.status <> 'completed'
  UNION ALL
  SELECT 'feedback_without_prediction', count(*)
  FROM feedback f
  LEFT JOIN predictions p USING (request_id)
  WHERE p.request_id IS NULL
  UNION ALL
  SELECT 'score_out_of_range', count(*)
  FROM predictions
  WHERE score < 0 OR score > 1 OR threshold < 0 OR threshold > 1
  UNION ALL
  SELECT 'invalid_label', count(*)
  FROM predictions
  WHERE label NOT IN ('ham', 'spam')
  UNION ALL
  SELECT 'negative_processing_ms', count(*)
  FROM predictions
  WHERE processing_ms < 0
  UNION ALL
  SELECT 'blank_model_version', count(*)
  FROM predictions
  WHERE btrim(model_version) = ''
  UNION ALL
  SELECT 'orphan_outbox', count(*)
  FROM outbox o
  LEFT JOIN requests r USING (request_id)
  WHERE r.request_id IS NULL;
$$;

CREATE OR REPLACE FUNCTION analytics_check_sources(p_cutoff timestamptz)
RETURNS void
LANGUAGE plpgsql
SET search_path = public
AS $$
DECLARE
  v_msg text;
BEGIN
  SELECT string_agg(format('%s=%s', check_name, violation_count), ', ' ORDER BY check_name)
  INTO v_msg
  FROM analytics_source_violations(p_cutoff)
  WHERE violation_count > 0;
  IF v_msg IS NOT NULL THEN
    RAISE EXCEPTION 'data quality failed: %', v_msg;
  END IF;
END;
$$;

CREATE OR REPLACE FUNCTION analytics_rebuild_staging(p_run_id uuid, p_cutoff timestamptz)
RETURNS integer
LANGUAGE plpgsql
SET search_path = public
AS $$
DECLARE
  v_rows integer := 0;
  v_batch integer;
BEGIN
  PERFORM set_config('TimeZone', 'UTC', true);
  LOCK TABLE analytics_build IN EXCLUSIVE MODE;
  IF EXISTS (
    SELECT 1 FROM etl_runs
    WHERE status = 'running' AND run_id <> p_run_id AND started_at > now() - interval '10 minutes'
  ) THEN
    RAISE EXCEPTION 'another analytics run is active';
  END IF;

  TRUNCATE
    mart_hourly_predictions_staging,
    mart_review_quality_staging,
    mart_hourly_text_features_staging,
    mart_queue_snapshot_staging;

  INSERT INTO mart_hourly_predictions_staging (
    hour_utc, model_version, prediction_count, flagged_count, flagged_share,
    latency_avg_ms, latency_p50_ms, latency_p95_ms, e2e_avg_ms
  )
  SELECT
    date_trunc('hour', p.predicted_at),
    p.model_version,
    count(*)::integer,
    count(*) FILTER (WHERE p.label = 'spam')::integer,
    count(*) FILTER (WHERE p.label = 'spam')::float8 / count(*),
    avg(p.processing_ms),
    percentile_cont(0.5) WITHIN GROUP (ORDER BY p.processing_ms),
    percentile_cont(0.95) WITHIN GROUP (ORDER BY p.processing_ms),
    avg(EXTRACT(EPOCH FROM (p.predicted_at - r.submitted_at)) * 1000.0)::float8
  FROM predictions p
  JOIN requests r USING (request_id)
  WHERE p.predicted_at <= p_cutoff
  GROUP BY 1, 2;
  GET DIAGNOSTICS v_batch = ROW_COUNT;
  v_rows := v_rows + v_batch;

  INSERT INTO mart_review_quality_staging (
    period_start, period_end, model_version, prediction_count, labeled_count,
    tp, fp, tn, fn, precision, recall, feedback_coverage
  )
  SELECT
    date_trunc('day', p.predicted_at),
    date_trunc('day', p.predicted_at) + interval '1 day',
    p.model_version,
    count(*)::integer,
    count(f.request_id)::integer,
    count(*) FILTER (WHERE p.label = 'spam' AND f.corrected_label = 'spam')::integer,
    count(*) FILTER (WHERE p.label = 'spam' AND f.corrected_label = 'ham')::integer,
    count(*) FILTER (WHERE p.label = 'ham' AND f.corrected_label = 'ham')::integer,
    count(*) FILTER (WHERE p.label = 'ham' AND f.corrected_label = 'spam')::integer,
    CASE
      WHEN count(*) FILTER (WHERE p.label = 'spam' AND f.corrected_label IN ('spam', 'ham')) = 0 THEN NULL
      ELSE count(*) FILTER (WHERE p.label = 'spam' AND f.corrected_label = 'spam')::float8
        / count(*) FILTER (WHERE p.label = 'spam' AND f.corrected_label IN ('spam', 'ham'))
    END,
    CASE
      WHEN count(*) FILTER (WHERE f.corrected_label = 'spam') = 0 THEN NULL
      ELSE count(*) FILTER (WHERE p.label = 'spam' AND f.corrected_label = 'spam')::float8
        / count(*) FILTER (WHERE f.corrected_label = 'spam')
    END,
    CASE
      WHEN count(*) = 0 THEN NULL
      ELSE count(f.request_id)::float8 / count(*)
    END
  FROM predictions p
  LEFT JOIN feedback f
    ON f.request_id = p.request_id
   AND f.updated_at <= p_cutoff
  WHERE p.predicted_at <= p_cutoff
  GROUP BY 1, 2, 3;
  GET DIAGNOSTICS v_batch = ROW_COUNT;
  v_rows := v_rows + v_batch;

  INSERT INTO mart_hourly_text_features_staging (
    hour_utc, model_version, message_count, avg_char_length, digit_share, url_like_count
  )
  SELECT
    date_trunc('hour', p.predicted_at),
    p.model_version,
    count(*)::integer,
    avg(length(r.text))::float8,
    CASE
      WHEN sum(length(r.text)) = 0 THEN NULL
      ELSE sum(length(regexp_replace(r.text, '[^0-9]', '', 'g')))::float8 / sum(length(r.text))
    END,
    count(*) FILTER (WHERE r.text ~* 'https?://|www\.')::integer
  FROM predictions p
  JOIN requests r USING (request_id)
  WHERE p.predicted_at <= p_cutoff
  GROUP BY 1, 2;
  GET DIAGNOSTICS v_batch = ROW_COUNT;
  v_rows := v_rows + v_batch;

  INSERT INTO mart_queue_snapshot_staging (
    snapshot_at, queued_count, failed_count, completed_count,
    oldest_queued_age_seconds, unpublished_outbox_count, oldest_unpublished_age_seconds
  )
  SELECT
    p_cutoff,
    q.queued_count,
    q.failed_count,
    (SELECT count(*) FROM predictions WHERE predicted_at <= p_cutoff)::integer,
    CASE WHEN q.queued_count = 0 THEN NULL ELSE q.oldest_queued_age END,
    u.unpublished_count,
    CASE WHEN u.unpublished_count = 0 THEN NULL ELSE u.oldest_unpublished_age END
  FROM (
    SELECT
      count(*) FILTER (WHERE status = 'queued' AND submitted_at <= p_cutoff)::integer AS queued_count,
      count(*) FILTER (WHERE status = 'failed' AND submitted_at <= p_cutoff)::integer AS failed_count,
      EXTRACT(EPOCH FROM (
        p_cutoff - min(submitted_at) FILTER (WHERE status = 'queued' AND submitted_at <= p_cutoff)
      ))::float8 AS oldest_queued_age
    FROM requests
  ) q
  CROSS JOIN (
    SELECT
      count(*)::integer AS unpublished_count,
      EXTRACT(EPOCH FROM (p_cutoff - min(rq.submitted_at)))::float8 AS oldest_unpublished_age
    FROM outbox o
    JOIN requests rq USING (request_id)
    WHERE o.published_at IS NULL AND rq.submitted_at <= p_cutoff
  ) u;
  GET DIAGNOSTICS v_batch = ROW_COUNT;
  v_rows := v_rows + v_batch;

  INSERT INTO analytics_build (id, run_id, data_cutoff)
  VALUES (TRUE, p_run_id, p_cutoff)
  ON CONFLICT (id) DO UPDATE
  SET run_id = EXCLUDED.run_id, data_cutoff = EXCLUDED.data_cutoff, rebuilt_at = now();
  RETURN v_rows;
END;
$$;

CREATE OR REPLACE FUNCTION analytics_staging_violations(p_cutoff timestamptz)
RETURNS TABLE (check_name text, violation_count bigint)
LANGUAGE sql
STABLE
SET search_path = public
AS $$
  SELECT 'hourly_bad_share', count(*)
  FROM mart_hourly_predictions_staging
  WHERE flagged_share IS NULL
     OR abs(flagged_share - flagged_count::float8 / prediction_count) > 1e-9
     OR hour_utc <> date_trunc('hour', hour_utc)
  UNION ALL
  SELECT 'hourly_total_mismatch', CASE
    WHEN coalesce((SELECT sum(prediction_count) FROM mart_hourly_predictions_staging), 0)
      = (SELECT count(*) FROM predictions WHERE predicted_at <= p_cutoff)
    THEN 0 ELSE 1 END
  UNION ALL
  SELECT 'quality_bad_ratio', count(*)
  FROM mart_review_quality_staging
  WHERE ((tp + fp) = 0 AND precision IS NOT NULL)
     OR ((tp + fp) > 0 AND (precision IS NULL OR abs(precision - tp::float8 / (tp + fp)) > 1e-9))
     OR ((tp + fn) = 0 AND recall IS NOT NULL)
     OR ((tp + fn) > 0 AND (recall IS NULL OR abs(recall - tp::float8 / (tp + fn)) > 1e-9))
     OR (prediction_count = 0 AND feedback_coverage IS NOT NULL)
     OR (prediction_count > 0 AND (
       feedback_coverage IS NULL
       OR abs(feedback_coverage - labeled_count::float8 / prediction_count) > 1e-9
     ))
     OR period_end <> period_start + interval '1 day'
     OR labeled_count <> tp + fp + tn + fn
  UNION ALL
  SELECT 'quality_total_mismatch', CASE
    WHEN coalesce((SELECT sum(prediction_count) FROM mart_review_quality_staging), 0)
      = (SELECT count(*) FROM predictions WHERE predicted_at <= p_cutoff)
     AND coalesce((SELECT sum(labeled_count) FROM mart_review_quality_staging), 0)
      = (
        SELECT count(*)
        FROM predictions p
        JOIN feedback f ON f.request_id = p.request_id AND f.updated_at <= p_cutoff
        WHERE p.predicted_at <= p_cutoff
      )
    THEN 0 ELSE 1 END
  UNION ALL
  SELECT 'features_total_mismatch', CASE
    WHEN coalesce((SELECT sum(message_count) FROM mart_hourly_text_features_staging), 0)
      = (SELECT count(*) FROM predictions WHERE predicted_at <= p_cutoff)
    THEN 0 ELSE 1 END
  UNION ALL
  SELECT 'queue_snapshot_missing', CASE
    WHEN (SELECT count(*) FROM mart_queue_snapshot_staging) = 1 THEN 0 ELSE 1 END
  UNION ALL
  SELECT 'queue_completed_mismatch', CASE
    WHEN (
      SELECT completed_count FROM mart_queue_snapshot_staging
    ) = (SELECT count(*) FROM predictions WHERE predicted_at <= p_cutoff)
    THEN 0 ELSE 1 END;
$$;

CREATE OR REPLACE FUNCTION analytics_check_staging(p_cutoff timestamptz)
RETURNS void
LANGUAGE plpgsql
SET search_path = public
AS $$
DECLARE
  v_msg text;
BEGIN
  PERFORM set_config('TimeZone', 'UTC', true);
  SELECT string_agg(format('%s=%s', check_name, violation_count), ', ' ORDER BY check_name)
  INTO v_msg
  FROM analytics_staging_violations(p_cutoff)
  WHERE violation_count > 0;
  IF v_msg IS NOT NULL THEN
    RAISE EXCEPTION 'mart quality failed: %', v_msg;
  END IF;
END;
$$;

CREATE OR REPLACE FUNCTION analytics_publish(p_run_id uuid)
RETURNS integer
LANGUAGE plpgsql
SET search_path = public
AS $$
DECLARE
  v_cutoff timestamptz;
  v_build uuid;
  v_rows integer;
BEGIN
  PERFORM set_config('TimeZone', 'UTC', true);
  LOCK TABLE analytics_build IN EXCLUSIVE MODE;
  SELECT data_cutoff INTO v_cutoff FROM etl_runs WHERE run_id = p_run_id AND status = 'running';
  IF v_cutoff IS NULL THEN
    RAISE EXCEPTION 'etl run % is not running', p_run_id;
  END IF;
  SELECT run_id INTO v_build FROM analytics_build WHERE id;
  IF v_build IS DISTINCT FROM p_run_id THEN
    RAISE EXCEPTION 'staging belongs to another run';
  END IF;

  PERFORM analytics_check_sources(v_cutoff);
  PERFORM analytics_check_staging(v_cutoff);

  DELETE FROM mart_hourly_predictions;
  DELETE FROM mart_review_quality;
  DELETE FROM mart_hourly_text_features;
  DELETE FROM mart_queue_snapshot;

  INSERT INTO mart_hourly_predictions SELECT * FROM mart_hourly_predictions_staging;
  INSERT INTO mart_review_quality SELECT * FROM mart_review_quality_staging;
  INSERT INTO mart_hourly_text_features SELECT * FROM mart_hourly_text_features_staging;
  INSERT INTO mart_queue_snapshot SELECT * FROM mart_queue_snapshot_staging;

  SELECT
    (SELECT count(*) FROM mart_hourly_predictions)
    + (SELECT count(*) FROM mart_review_quality)
    + (SELECT count(*) FROM mart_hourly_text_features)
    + (SELECT count(*) FROM mart_queue_snapshot)
  INTO v_rows;

  UPDATE etl_runs
  SET status = 'success', completed_at = now(), row_count = v_rows, error_message = NULL
  WHERE run_id = p_run_id AND status = 'running';
  IF NOT FOUND THEN
    RAISE EXCEPTION 'etl run % disappeared before publish', p_run_id;
  END IF;
  RETURN v_rows;
END;
$$;

CREATE OR REPLACE FUNCTION analytics_mark_failed(p_run_id uuid, p_message text)
RETURNS void
LANGUAGE plpgsql
SET search_path = public
AS $$
BEGIN
  UPDATE etl_runs
  SET status = 'failed', completed_at = now(), error_message = left(coalesce(p_message, 'failed'), 2000)
  WHERE run_id = p_run_id AND status = 'running';
END;
$$;
