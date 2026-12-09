# SMS Spam Review

Сервис предварительной фильтрации англоязычных SMS для модератора.
Подозрительные сообщения отмечаются для проверки, автоматического удаления нет.
Польза — очередь ручного просмотра вместо сплошного чтения. Снижение затрат на реальном потоке не измерялось.

![Архитектура](docs/architecture.svg)

```mermaid
flowchart LR
  UI[Streamlit] --> API[FastAPI]
  API --> DB[(PostgreSQL)]
  DB --> P[Outbox publisher]
  P --> K[Kafka sms.requests]
  K --> W[ML worker]
  W --> DB
  ETL[Airflow refresh_analytics] --> DB
  API --> Prom[Prometheus]
  W --> Prom
  P --> Prom
  Prom --> G[Grafana]
  DB --> G
  DB --> UI
```

## Где работать

Роли: [docs/TEAM.md](docs/TEAM.md). Контракты: [docs/CONTRACTS.md](docs/CONTRACTS.md). Данные: [docs/DATA.md](docs/DATA.md).
[Выбор UCI или Super SMS и внешняя проверка IMC](docs/DATASETS.md).
Основная модель проверена отдельно на независимых сообщениях IMC: Recall 59.43%
против 95.31% на исходном test UCI. Это ограничение переносимости, а не доказательство
качества на современном потоке. Отдельный Super SMS-кандидат повышает обнаружение
на общем holdout, но превышает ориентир ложных срабатываний; default не изменён.
Измеренные результаты и split hashes: [evaluation.json](reports/evaluation.json).
Модель и её версия: [manifest.json](models/manifest.json).
Проверки: [docs/VALIDATION.md](docs/VALIDATION.md). Мониторинг: [docs/MONITORING.md](docs/MONITORING.md).
Одностраничное описание: [docs/one-pager.pdf](docs/one-pager.pdf), исходник [docs/one-pager.html](docs/one-pager.html).

| Путь | Содержимое |
| --- | --- |
| services/ui/ | форма, пакет CSV, история, фильтры, графики, обратная связь, ссылка на OpenAPI |
| services/api/ | приём запроса, история, feedback, аналитика, OpenAPI |
| services/publisher/ | доставка outbox в Kafka после подтверждения брокера |
| services/worker/ | инференс, запись предсказания, затем commit offset |
| monitoring/ | Prometheus, дашборды Grafana и два алерта |
| training/ | скачивание, аудит, split, сравнение, выбор порога, экспорт |
| ml/ и models/ | общий инференс и начальная модель, обучение для запуска не нужно |
| dags/ и analytics/ | проверки и витрины каждые 5 минут |
| sample_data/ | синтетический CSV без личных данных |

## Запуск

Нужен Docker. Локальный Python для обычного запуска не нужен. Учётные записи Kaggle и ключи внешних API не нужны.

```bash
docker compose up -d --build
docker compose ps
```

Первый запуск дольше: скачиваются образы, ставятся зависимости и создаётся служебная база Airflow.
Когда сервисы healthy, открыть:

| Куда | Адрес | Вход |
| --- | --- | --- |
| Интерфейс модератора | http://localhost:8501 | не требуется |
| OpenAPI | http://localhost:8000/docs | не требуется |
| Grafana | http://localhost:3002 | admin / admin |
| Airflow | http://localhost:8080 | admin / admin |
| Prometheus | http://localhost:9095 | не требуется |
| Метрики worker | http://localhost:8001/metrics | не требуется |

Grafana и Prometheus опубликованы на 3002 и 9095, чтобы не занимать 3000 и 9090, если на машине уже есть другой локальный стенд.
PostgreSQL с компьютера: `localhost:5433`, пользователь `sms`, пароль `sms_local_password`, база `sms`.
Kafka с компьютера: `localhost:9094`. Из контейнеров: `postgres:5432` и `kafka:9092`.
Для своих значений скопируйте `.env.example` в `.env`. Смена пароля не переписывает уже созданный volume PostgreSQL.

Остановка с сохранением истории: `docker compose down`.
`docker compose down -v` удаляет данные этого проекта. Это команда осознанного сброса, не обычная остановка.

## Сценарий демонстрации

1. Открыть UI. Отправить пример обычного SMS и пример подозрительного. Дождаться метки, score, порога и `model_version`. Сообщение при этом не удаляется.
2. Скачать пример CSV и отправить пакет. В истории у каждого `request_id` один результат.
3. На вкладке «Идемпотентность» повторить тот же ключ и текст, затем тот же ключ с другим текстом. Второй случай возвращает конфликт.
4. Исправить метку. Подпись в UI говорит, что качество в витрине изменится после ETL, не в ту же секунду.
5. Открыть аналитику и Grafana. DAG `refresh_analytics` не на паузе и идёт каждые 5 минут. Для немедленного пересчёта: Airflow → Trigger или `docker compose exec airflow-scheduler python -m analytics.refresh`.
6. Остановить worker: `docker compose stop worker`. Отправить ещё сообщения, показать очередь, затем `docker compose start worker` и дождаться результатов без второй копии предсказания.
7. Показать два алерта в Grafana: зависшая очередь и устаревшие витрины. Пороги и проверка описаны в [docs/MONITORING.md](docs/MONITORING.md).

Пустая precision или recall — нет знаменателя, это не ноль. Рядом есть число размеченных и coverage. Обратная связь добровольная и не является recall всего потока.

## Обучение

Для инференса обучение не запускать. Повторить эксперимент, если нужен новый артефакт:

```bash
python -m venv .venv
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m training.train
```

Команда скачивает UCI, проверяет SHA-256 и перезаписывает `models/` и `reports/evaluation.json`.
На работающем стенде это отдельный шаг: контейнер worker нужно пересобрать, чтобы он увидел новый файл.
Порог по test не подбирается. Команды Windows те же через `.\.venv\Scripts\python.exe`.

## Замер

Скрипт отправляет синтетические тексты в уже поднятый API и считает интервал от `submitted_at` до `predicted_at`.
Тексты в отчёт не записываются.

```bash
python scripts/measure_e2e.py --count 100 --rate 1
```

Отчёт: `reports/e2e-benchmark.json`. Цель стенда — p95 не больше 5 секунд при 1 запросе/с и завершение всех принятых запросов. Это не SLA и не высокая доступность.
Прогон 09.12.2026 на этой машине: 100 из 100 завершены, p50 262.8 мс, p95 491.5 мс. Подробности в [docs/VALIDATION.md](docs/VALIDATION.md) и в one-pager.

## Локальные проверки

```bash
python -m venv .venv
.venv/bin/python -m pip install -r requirements-dev.txt
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check .
.venv/bin/python -m ruff format --check .
docker compose config -q
```

Сквозной прогон по живому стенду, без остановки контейнеров:

```bash
SMS_E2E=1 .venv/bin/python -m pytest -q tests/e2e/test_live_api.py
```

Проверки остановки worker, PostgreSQL и Kafka описаны в [docs/VALIDATION.md](docs/VALIDATION.md) и включаются отдельно через `SMS_INTEGRATION=1` и `SMS_FAILURE_TESTS=1`.

## Ограничения

Один брокер и локальные volumes не являются высокодоступным кластером.
Потеря диска или всего Docker volume не считается покрытым сценарием: проверяется перезапуск контейнера с сохранённым volume.
Оценка на старом англоязычном корпусе не подтверждает качество на современных SMS, русском языке или реальном потоке.
Без истинных меток на всём входящем потоке recall этого потока не объявляется.
Пустая очередь не доказывает правильность модели.
Источник данных: UCI SMS Spam Collection, Almeida и Hidalgo, CC BY 4.0, DOI 10.24432/C5CC84.
