-- Добавляем max_attempts для publisher
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS max_attempts integer NOT NULL DEFAULT 10;

-- Индексы для производительности
CREATE INDEX IF NOT EXISTS idx_requests_status_submitted 
ON requests(status, submitted_at DESC);

CREATE INDEX IF NOT EXISTS idx_predictions_model_predicted 
ON predictions(model_version, predicted_at DESC);

-- Функции для worker'а
CREATE OR REPLACE FUNCTION complete_prediction(
    p_request_id uuid,
    p_label text,
    p_score double precision,
    p_threshold double precision,
    p_model_version text,
    p_processing_ms double precision
) RETURNS void AS $$
BEGIN
    INSERT INTO predictions (request_id, label, score, threshold, model_version, processing_ms)
    VALUES (p_request_id, p_label, p_score, p_threshold, p_model_version, p_processing_ms);
    
    UPDATE requests
    SET status = 'completed'
    WHERE request_id = p_request_id AND status = 'queued';
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION fail_prediction(
    p_request_id uuid,
    p_error_code text
) RETURNS void AS $$
BEGIN
    UPDATE requests
    SET status = 'failed', error_code = p_error_code
    WHERE request_id = p_request_id AND status = 'queued';
END;
$$ LANGUAGE plpgsql;
