"""Moderator UI for the SMS review service.

The browser talks to Streamlit. Streamlit calls the API. Message text is shown
to the moderator and is not written to the application log.
"""

import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import streamlit as st

from client import (
    fetch_analytics,
    fetch_history,
    fetch_request,
    format_error,
    parse_messages_csv,
    request_json,
    submit_feedback,
    submit_request,
)

API_BASE_URL = os.environ.get("API_BASE_URL", "http://localhost:8000")
PUBLIC_API_URL = os.environ.get("PUBLIC_API_URL", "http://localhost:8000")
PUBLIC_GRAFANA_URL = os.environ.get("PUBLIC_GRAFANA_URL", "http://localhost:3002")
PUBLIC_AIRFLOW_URL = os.environ.get("PUBLIC_AIRFLOW_URL", "http://localhost:8080")
SAMPLE_PATH = Path(__file__).with_name("sample_messages.csv")
LABEL_HELP = {"ham": "не спам", "spam": "на проверку"}


def label_text(value):
    if not value:
        return "—"
    hint = LABEL_HELP.get(value)
    return f"{value} · {hint}" if hint else str(value)


def iso_z(value):
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def poll_request(request_id, timeout_s, progress, progress_base, progress_span):
    deadline = time.monotonic() + timeout_s
    last = (0, {"detail": "timeout"})
    started = time.monotonic()
    while time.monotonic() < deadline:
        last = fetch_request(API_BASE_URL, request_id)
        code, body = last
        if code == 200 and body.get("status") in {"completed", "failed"}:
            return last
        elapsed = time.monotonic() - started
        fraction = min(elapsed / timeout_s, 0.95)
        progress.progress(
            progress_base + progress_span * fraction,
            text="Запрос в очереди. Результат появится после worker.",
        )
        time.sleep(0.5)
    return last


def show_prediction(body):
    prediction = body.get("prediction") or {}
    left, middle, right = st.columns(3)
    left.metric("Решение", label_text(prediction.get("label")))
    score = prediction.get("score")
    middle.metric("Score spam", "—" if score is None else f"{float(score):.4f}")
    right.metric("Версия модели", prediction.get("model_version") or "—")
    threshold = prediction.get("threshold")
    threshold_text = "—" if threshold is None else f"{float(threshold):.4f}"
    st.caption(
        "Score — оценка класса spam, не калиброванная вероятность. "
        f"Порог {threshold_text}. Сообщение не удалено: spam означает очередь на проверку."
    )
    st.code(body.get("request_id", ""), language=None)


def remember_submission(key, text, body):
    st.session_state["last_key"] = key
    st.session_state["last_text"] = text
    st.session_state["last"] = body


def render_feedback(body):
    if body.get("status") != "completed":
        return
    request_id = body["request_id"]
    current = (body.get("feedback") or {}).get("label")
    st.write("Обратная связь модератора:", label_text(current) if current else "ещё нет")
    ham, spam = st.columns(2)
    choice = None
    if ham.button("Это ham", key=f"ham-{request_id}"):
        choice = "ham"
    if spam.button("Это spam", key=f"spam-{request_id}"):
        choice = "spam"
    if choice:
        code, saved = submit_feedback(API_BASE_URL, request_id, choice)
        if code == 200:
            body.setdefault("feedback", {})["label"] = choice
            st.session_state["last"] = body
            st.success(
                "Метка сохранена. Витрина качества обновится на следующем запуске DAG, не мгновенно."
            )
        else:
            st.error(format_error(saved))


def render_send():
    st.subheader("Одно сообщение")
    st.caption("Англоязычный текст от 1 до 2000 символов. Пустая строка не отправляется.")
    if "draft" not in st.session_state:
        st.session_state.draft = ""
    examples = st.columns(2)
    if examples[0].button("Пример обычного SMS"):
        st.session_state.draft = "Meeting tomorrow at six please confirm"
    if examples[1].button("Пример подозрительного SMS"):
        st.session_state.draft = "Claim your free cash prize now call today"
    st.text_area("Текст", key="draft", height=120)
    if st.button("Отправить на проверку", type="primary"):
        text = st.session_state.draft
        if not text or not text.strip():
            st.error("Введите непустой текст.")
        elif len(text) > 2000:
            st.error("Текст длиннее 2000 символов.")
        else:
            key = str(uuid.uuid4())
            progress = st.progress(0.05, text="Сохраняем запрос")
            code, body = submit_request(API_BASE_URL, text, key)
            if code != 202 or "request_id" not in body:
                progress.empty()
                st.error(format_error(body))
            else:
                progress.progress(0.2, text=f"Принят {body['request_id']}")
                code, ready = poll_request(body["request_id"], 90, progress, 0.2, 0.8)
                progress.progress(1.0, text="Проверка статуса завершена")
                if code == 200 and ready.get("status") == "completed":
                    remember_submission(key, text, ready)
                    st.success("Предсказание записано в базу.")
                elif code == 200 and ready.get("status") == "failed":
                    remember_submission(key, text, ready)
                    st.error(f"Запрос завершился с ошибкой: {ready.get('error_code') or 'failed'}")
                else:
                    remember_submission(
                        key, text, {"request_id": body["request_id"], "status": "queued"}
                    )
                    st.warning(
                        "Запрос остаётся в очереди. Если worker остановлен, результат появится после запуска. "
                        f"request_id: {body['request_id']}"
                    )
    last = st.session_state.get("last")
    if last and last.get("prediction"):
        show_prediction(last)
        render_feedback(last)
    with st.expander("Идемпотентность"):
        st.caption(
            "Тот же Idempotency-Key и тот же текст возвращают уже созданный запрос. "
            "Тот же ключ и другой текст — конфликт 409."
        )
        saved_key = st.session_state.get("last_key")
        saved_text = st.session_state.get("last_text")
        if not saved_key:
            st.write("Сначала отправьте сообщение на этой вкладке.")
        else:
            st.code(saved_key, language=None)
            same, changed = st.columns(2)
            if same.button("Повторить тот же ключ и текст"):
                code, body = submit_request(API_BASE_URL, saved_text, saved_key)
                if code == 202:
                    st.success(f"Тот же request_id: {body.get('request_id')}")
                else:
                    st.error(format_error(body))
            if changed.button("Тот же ключ, другой текст"):
                code, body = submit_request(API_BASE_URL, saved_text + " changed", saved_key)
                if code == 409:
                    st.success("Конфликт ключа получен, второй запрос не создан.")
                else:
                    st.error(f"Ожидался 409, получен {code}: {format_error(body)}")


def _submit_batch(raw):
    try:
        texts = parse_messages_csv(raw)
    except ValueError as exc:
        st.error(str(exc).split(": ", 1)[-1])
        return
    progress = st.progress(0.0, text=f"0 / {len(texts)}")
    rows = []
    for index, text in enumerate(texts, start=1):
        code, body = submit_request(API_BASE_URL, text, str(uuid.uuid4()))
        request_id = body.get("request_id") if code == 202 else None
        rows.append(
            {
                "text": text,
                "request_id": request_id,
                "http": code,
                "error": None if request_id else format_error(body),
            }
        )
        progress.progress(0.5 * index / len(texts), text=f"Принято {index} / {len(texts)}")
    pending = [row for row in rows if row["request_id"]]
    deadline = time.monotonic() + 180
    while pending and time.monotonic() < deadline:
        still = []
        for row in pending:
            code, body = fetch_request(API_BASE_URL, row["request_id"])
            status = body.get("status") if code == 200 else None
            if status in {"completed", "failed"}:
                prediction = body.get("prediction") or {}
                row["status"] = status
                row["label"] = prediction.get("label")
                row["score"] = prediction.get("score")
                row["model_version"] = prediction.get("model_version")
                row["error"] = body.get("error_code")
            else:
                row["status"] = status or "queued"
                still.append(row)
        pending = still
        done = len(texts) - len(pending)
        progress.progress(0.5 + 0.5 * done / len(texts), text=f"Готово {done} / {len(texts)}")
        if pending:
            time.sleep(0.5)
    for row in pending:
        row["status"] = "queued"
    progress.progress(1.0, text="Пакет обработан настолько, насколько ответил worker")
    st.session_state["batch_rows"] = rows
    _show_batch(rows)


def _show_batch(rows):
    frame = pd.DataFrame(rows)
    visible = frame.drop(columns=["text"]).copy()
    if "score" in visible.columns:
        visible["score"] = visible["score"].map(
            lambda value: None if value is None else round(float(value), 4)
        )
    st.dataframe(visible, use_container_width=True, hide_index=True)
    st.caption("Текст пакета есть в истории. В эту таблицу он не дублируется вторым журналом.")
    queued = sum(1 for row in rows if row.get("status") == "queued")
    if queued:
        st.warning(f"В очереди осталось {queued}. После запуска worker обновите историю.")


def render_batch():
    st.subheader("Пакет CSV")
    st.caption("Колонка text, до 1000 строк. Каждая строка — отдельный запрос со своим ключом.")
    st.download_button(
        "Скачать пример CSV",
        SAMPLE_PATH.read_bytes(),
        file_name="messages.csv",
        mime="text/csv",
    )
    upload = st.file_uploader("CSV", type=["csv"])
    send = st.button("Отправить пакет", type="primary")
    if send:
        if upload is None:
            st.error("Выберите CSV с колонкой text.")
        else:
            _submit_batch(upload.getvalue())
    saved = st.session_state.get("batch_rows")
    if saved and not send:
        _show_batch(saved)


def render_history():
    st.subheader("История")
    st.caption("Фильтры читают PostgreSQL через API. Пустой результат значит, что таких строк нет.")
    filters = st.columns(4)
    label = filters[0].selectbox("Метка модели", ["все", "spam", "ham"])
    model_version = filters[1].text_input("model_version", placeholder="sms-v1-...")
    use_dates = filters[2].checkbox("Фильтр по дате отправки")
    params = {"limit": 50, "offset": 0}
    if label != "все":
        params["label"] = label
    if model_version.strip():
        params["model_version"] = model_version.strip()
    start_date = end_date = None
    if use_dates:
        start_date = filters[3].date_input("С", key="history-from")
        end_date = st.date_input("По", key="history-to")
        params["from"] = datetime(
            start_date.year, start_date.month, start_date.day, tzinfo=timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
        params["to"] = datetime(
            end_date.year, end_date.month, end_date.day, 23, 59, 59, tzinfo=timezone.utc
        ).strftime("%Y-%m-%dT%H:%M:%SZ")
    if start_date and end_date and start_date > end_date:
        st.error("Дата «С» позже даты «По».")
        return
    code, body = fetch_history(API_BASE_URL, params)
    if code != 200:
        st.error(format_error(body))
        return
    items = body.get("items") or []
    st.write(f"Показано {len(items)} из {body.get('total', 0)}")
    if not items:
        st.info("История пуста для этого фильтра.")
        return
    table = []
    for item in items:
        prediction = item.get("prediction") or {}
        feedback = item.get("feedback") or {}
        table.append(
            {
                "submitted_at": item.get("submitted_at"),
                "status": item.get("status"),
                "label": prediction.get("label"),
                "score": prediction.get("score"),
                "model_version": prediction.get("model_version"),
                "feedback": feedback.get("label"),
                "request_id": item.get("request_id"),
                "text": item.get("text"),
            }
        )
    frame = pd.DataFrame(table)
    if "score" in frame.columns:
        frame["score"] = frame["score"].map(
            lambda value: None if value is None else round(float(value), 4)
        )
    st.dataframe(frame, use_container_width=True, hide_index=True)
    completed = [item for item in items if item.get("status") == "completed"]
    if not completed:
        return
    st.subheader("Исправить метку")
    selected = st.selectbox("request_id", [item["request_id"] for item in completed])
    choice = st.radio("Правильная метка", ["ham", "spam"], horizontal=True)
    if st.button("Сохранить разметку"):
        code, saved = submit_feedback(API_BASE_URL, selected, choice)
        if code == 200:
            st.success(
                "Сохранено. Качество в аналитике изменится после ближайшего ETL, не в ту же секунду."
            )
        else:
            st.error(format_error(saved))


def render_analytics():
    st.subheader("Аналитика по витринам")
    st.caption(
        "Графики строятся по mart-таблицам, а не по обучающему корпусу. "
        "Пустая precision или recall — нет знаменателя, это не ноль. "
        "Рядом всегда есть размер размеченной выборки и coverage."
    )
    use_dates = st.checkbox("Ограничить графики датами", key="analytics-dates")
    params = {}
    start_date = end_date = None
    if use_dates:
        filters = st.columns(2)
        start_date = filters[0].date_input("Витрины с", key="analytics-from")
        end_date = filters[1].date_input("Витрины по", key="analytics-to")
        params["from"] = iso_z(datetime(start_date.year, start_date.month, start_date.day))
        params["to"] = iso_z(datetime(end_date.year, end_date.month, end_date.day, 23, 59, 59))
    if start_date and end_date and start_date > end_date:
        st.error("Дата «с» позже даты «по».")
        return
    code, body = fetch_analytics(API_BASE_URL, params)
    if code != 200:
        st.error(format_error(body))
        return
    marts = body.get("marts") or {}
    fresh = st.columns(3)
    fresh[0].metric("Последний успешный ETL", body.get("last_successful_etl") or "ещё не было")
    fresh[1].metric("data_cutoff", body.get("data_cutoff") or "—")
    fresh[2].metric("Строк витрин", "—" if body.get("row_count") is None else body.get("row_count"))
    if not body.get("last_successful_etl"):
        st.info(
            "Витрины появятся после DAG refresh_analytics. Он запускается сам каждые 5 минут. "
            f"Ручной запуск: Airflow {PUBLIC_AIRFLOW_URL} или "
            "`docker compose exec airflow-scheduler python -m analytics.refresh`."
        )
    queue = marts.get("queue") or {}
    if queue:
        stats = st.columns(4)
        stats[0].metric("В очереди", queue.get("queued_count"))
        stats[1].metric("Не опубликован outbox", queue.get("unpublished_outbox_count"))
        age = queue.get("oldest_queued_age_seconds")
        stats[2].metric(
            "Возраст старейшего queued, с", "—" if age is None else round(float(age), 1)
        )
        stats[3].metric("Завершено на срезе", queue.get("completed_count"))
        st.caption(
            "Снимок очереди — состояние на data_cutoff. Почасовые графики ниже фильтруются датами."
        )
    hourly = pd.DataFrame(marts.get("hourly_predictions") or [])
    if hourly.empty:
        st.write("Почасовых предсказаний в выбранном окне нет.")
    else:
        hourly["hour_utc"] = pd.to_datetime(hourly["hour_utc"], utc=True)
        hourly = hourly.sort_values("hour_utc")
        st.line_chart(hourly, x="hour_utc", y=["prediction_count", "flagged_count"])
        share = hourly[["hour_utc", "flagged_share"]].copy()
        st.caption(
            "Доля flagged = предсказания spam / все предсказания часа. Это не доля истинных спам-сообщений."
        )
        st.line_chart(share, x="hour_utc", y="flagged_share")
        latency = hourly[["hour_utc", "latency_p50_ms", "latency_p95_ms", "e2e_avg_ms"]].copy()
        st.caption(
            "latency_* — processing_ms модели и записи. e2e_avg_ms — predicted_at минус submitted_at. "
            "Это разные интервалы."
        )
        st.line_chart(latency, x="hour_utc", y=["latency_p50_ms", "latency_p95_ms", "e2e_avg_ms"])
    quality = pd.DataFrame(marts.get("review_quality") or [])
    st.subheader("Качество по обратной связи")
    if quality.empty:
        st.write("Строк качества в выбранном окне нет.")
    else:
        show = quality.copy()
        for column in ("precision", "recall", "feedback_coverage"):
            if column in show.columns:
                show[column] = show[column].map(
                    lambda value: None if value is None else round(float(value), 4)
                )
        st.dataframe(show, use_container_width=True, hide_index=True)
        plot = quality.dropna(subset=["precision", "recall"], how="all")
        if plot.empty:
            st.info(
                "Precision и recall отсутствуют: нет размеченных spam-предсказаний или нет истинных spam в feedback. "
                "Пустое значение не заменено нулём."
            )
        else:
            plot = plot.copy()
            plot["period_start"] = pd.to_datetime(plot["period_start"], utc=True)
            st.line_chart(plot, x="period_start", y=["precision", "recall", "feedback_coverage"])
        labeled = int(quality["labeled_count"].fillna(0).sum()) if "labeled_count" in quality else 0
        total = (
            int(quality["prediction_count"].fillna(0).sum()) if "prediction_count" in quality else 0
        )
        st.caption(
            f"В окне размечено {labeled} из {total} предсказаний. "
            "Это добровольная разметка, не случайная выборка и не recall всего потока."
        )
    features = pd.DataFrame(marts.get("text_features") or [])
    if not features.empty:
        st.subheader("Признаки входящих текстов")
        st.caption(
            "Средняя длина, доля цифр и число сообщений с признаком URL. Это не признаки обучения."
        )
        features["hour_utc"] = pd.to_datetime(features["hour_utc"], utc=True)
        features = features.sort_values("hour_utc")
        st.line_chart(features, x="hour_utc", y=["avg_char_length", "url_like_count"])
        st.dataframe(features, use_container_width=True, hide_index=True)


def render_sidebar():
    st.sidebar.header("SMS Spam Review")
    st.sidebar.markdown(f"[OpenAPI]({PUBLIC_API_URL}/docs)")
    st.sidebar.markdown(f"[Grafana]({PUBLIC_GRAFANA_URL})")
    st.sidebar.markdown(f"[Airflow]({PUBLIC_AIRFLOW_URL})")
    st.sidebar.caption(
        "Grafana и Airflow: admin / admin. PostgreSQL: sms / sms_local_password, база sms."
    )
    ready_code, ready = request_json("GET", API_BASE_URL.rstrip("/") + "/health/ready", timeout=3)
    if ready_code == 200:
        st.sidebar.success("API готов")
    else:
        st.sidebar.error(format_error(ready))
    st.sidebar.caption("Модератор проверяет отмеченные сообщения. Сервис сам ничего не удаляет.")


def main():
    st.set_page_config(page_title="SMS Spam Review", layout="wide")
    render_sidebar()
    st.title("Проверка SMS перед модерацией")
    st.info(
        "Сервис отмечает подозрительные англоязычные SMS для ручной проверки. "
        "Автоматического удаления нет. Метка spam — приоритет просмотра, а не приговор."
    )
    send, batch, history, analytics = st.tabs(["Отправка", "Пакет CSV", "История", "Аналитика"])
    with send:
        render_send()
    with batch:
        render_batch()
    with history:
        render_history()
    with analytics:
        render_analytics()


main()
