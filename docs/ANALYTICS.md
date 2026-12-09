# Аналитические витрины

Airflow DAG `refresh_analytics` каждые 5 минут пересчитывает витрины PostgreSQL.
Ручной запуск: Airflow → Trigger, либо

```powershell
docker compose exec airflow-scheduler python -m analytics.refresh
```

Один активный запуск. Повтор того же `data_cutoff` заменяет строки и не добавляет вторую копию агрегата.
Ошибка обязательной проверки не публикует частичный результат: предыдущие витрины остаются.

## Шаги

1. `fix_cutoff` записывает `etl_runs` со статусом `running` и временем среза.
2. `check_sources` проверяет целостность `requests`, `predictions`, `feedback`, `outbox`.
3. `rebuild_staging` считает строки с `predicted_at <= data_cutoff`.
4. `check_staging` сверяет суммы, доли и пустые знаменатели.
5. `publish` в одной транзакции удаляет старые строки витрин, вставляет staging и ставит `success`.

Если шаг 2 или 4 падает, `publish` не выполняется. `mark_failed` переводит запуск в `failed`.

## Формулы

Время витрин — UTC. `latency_*` — это `processing_ms` (модель и запись), не end-to-end.
`e2e_avg_ms` — среднее `(predicted_at - submitted_at)` в миллисекундах. Это другой интервал.

| Витрина | Ключ | Показатель | Формула |
| --- | --- | --- | --- |
| `mart_hourly_predictions` | UTC-час + `model_version` | объём | число predictions в часе |
| | | доля flagged | `label = spam` / объём |
| | | задержка | среднее, p50 и p95 `processing_ms` |
| `mart_review_quality` | UTC-сутки + `model_version` | TP/FP/TN/FN | только feedback с `updated_at <= data_cutoff` |
| | | precision | `TP / (TP + FP)`, иначе NULL |
| | | recall | `TP / (TP + FN)`, иначе NULL |
| | | coverage | число размеченных / predictions, иначе NULL |
| `mart_hourly_text_features` | UTC-час + `model_version` | длина, цифры, URL | среднее число символов, доля `0-9`, число текстов с `http://`, `https://` или `www.` |
| `mart_queue_snapshot` | `data_cutoff` | очередь | текущие `queued`/`failed`, возраст старейшего queued, неопубликованный outbox |

Пустой знаменатель — отсутствие метрики, не ноль. Обратная связь добровольная: рядом всегда есть `labeled_count` и `feedback_coverage`. Это не случайная выборка и не качество на всём потоке.

Почасовые и качественные счётчики одного среза зависят только от predictions и feedback, видимых на `data_cutoff`. Повтор их не меняет. Снимок очереди — операционное состояние на момент публикации: повтор заменяет строку с тем же `snapshot_at`, но статус запроса мог измениться после среза.

`etl_runs.row_count` — число опубликованных строк всех витрин, включая одну строку очереди. Сам журнал запусков при повторе растёт: каждый запуск — новая строка, это не агрегат.

## Проверка

```powershell
docker compose up -d --build
docker compose ps
```

Airflow: http://localhost:8080 (`admin` / `admin`). DAG не на паузе. Первый старт скачивает образ и создаёт служебную базу `airflow`; это дольше обычного перезапуска.

```powershell
docker compose exec postgres psql -U sms -d sms -c "SELECT status, data_cutoff, row_count FROM etl_runs ORDER BY started_at DESC LIMIT 5;"
docker compose exec postgres psql -U sms -d sms -c "SELECT hour_utc, model_version, prediction_count, flagged_share FROM mart_hourly_predictions ORDER BY hour_utc DESC LIMIT 10;"
```

Повторите Trigger без новых predictions. Число строк `mart_hourly_predictions` и `prediction_count` выбранного часа не удваиваются. В `etl_runs` появляется ещё одна успешная строка. Дублей ключа нет: первичный ключ `(hour_utc, model_version)`.

`GET http://localhost:8000/v1/analytics` возвращает `last_successful_etl`, `data_cutoff` и строки витрин. До первой успешной публикации время пустое.

Чтобы увидеть ошибку проверки, не нужно портить данные постоянно. Обязательные проверки — `completed_without_prediction`, prediction у незавершённого запроса, score вне `[0, 1]`, пустая версия модели, отрицательный `processing_ms`, чужой outbox. Любая из них останавливает публикацию.
