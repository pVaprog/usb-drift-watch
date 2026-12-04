# USB Drift Watch

Учебный MLOps-стенд для USB-аудита. Данные синтетические, никакие реальные
устройства, сотрудники или рабочие журналы не используются. Стенд демонстрирует
разницу между необычным событием, дрейфом входных данных и пропажей полей в логах.

## Установка на Windows

Нужен Docker Desktop в режиме Linux containers. Git нужен для сдачи
репозитория, Python на хосте и DVC понадобятся только для команды dvc repro.
Kafka, n8n, Grafana и Prometheus отдельно не устанавливаются.
Распакуйте архив, откройте PowerShell в папке с compose.yaml. Команды по одной:

    docker run --rm hello-world
    docker compose config --quiet
    docker compose build api
    docker compose run --rm --no-deps api python generate.py
    docker compose run --rm --no-deps api python train.py
    docker compose up -d
    docker compose ps -a

kafka-init должен завершиться с кодом 0: это разовая команда создания топика.
Если первые строки не работают, сначала исправьте ошибку Docker или загрузки
образа. Успех compose up сам по себе не подтверждает доставку событий. Чтобы отдельно
проверить расчёт именно Evidently, запустите:

    docker compose exec -T api python core.py

## Единственная ручная настройка n8n

1. На http://localhost:5678 создайте локального владельца n8n, если это первый запуск.
   Не используйте реальные общие пароли или данные предприятия.
2. Создайте новый workflow и импортируйте n8n/workflow.json через меню Import from File.
3. Откройте Kafka Trigger: Topic **usb.events**, Group ID **usb-n8n**.
   Добавьте Kafka credential: Client ID **usb-n8n**, Brokers **kafka:9092**,
   **SSL off**, **Authentication off**. Это допустимо только для этого изолированного
   учебного стенда. Kafka не публикуется на порту хоста.
4. Сохраните и **Publish**. Не оставляйте workflow в режиме ручной прослушки.
   HTTP Request уже настроен на POST http://api:8000/event с телом JSON.
5. Первое контрольное окно:

       docker compose exec -T api python replay.py normal

   Успех: в Executions зелёные запуски, команда выводит JSON итогов окна, HTTP GET
   http://localhost:8000/latest показывает результат. Затем откройте в Grafana
   http://localhost:3000 дашборд **USB Drift Watch** (первый локальный вход
   admin/admin; Grafana предложит сменить пароль).
6. Демонстрация:

       docker compose exec -T api python replay.py all

   Между сценариями примерно 10 секунд для обновления Grafana. Можно запускать
   их отдельно: normal, anomaly, replacement, parser.

## Что показывать

- **normal:** небольшой или нулевой счётчик аномалий, тревог дрейфа и качества нет.
- **anomaly:** выросло число оценённых аномалий по числу хостов в час,
  но ассортимент устройств существенно не изменился.
- **replacement:** больше устройств семейства C, Evidently сравнивает пропорции
  с эталоном и показывает дрейф. Тестовый список заранее разрешённых идентификаторов
  позволяет отдельно вывести признак плановой замены. Сам дрейф причину не доказывает.
- **parser:** выросла доля записей без идентификатора, система воздерживается от
  оценки этих событий и сигнализирует о качестве. Отсутствие оценки не означает норму.

На панели три основных сигнала, две линии с порогами и счётчики.
SQL-журнал: work/events.db; итог окна: GET /latest; результаты обучения:
work/model/results.json. В Prometheus на http://localhost:9090/targets цель
usb-drift-watch должна быть UP.

При сбое проверяйте отдельно: docker compose ps -a, Executions в n8n,
docker compose logs api --tail 50, /health, затем Prometheus. Для проверки
только API можно передать --direct к replay.py. Это обход Kafka/n8n;
такой запуск не заменяет сквозное демо.

## Воспроизводимость и MLflow

На хосте, если Git и Python установлены:

    git init
    py -3.13 -m venv .venv
    .\.venv\Scripts\python.exe -m pip install dvc
    .\.venv\Scripts\dvc.exe init
    .\.venv\Scripts\dvc.exe repro

При первом dvc repro сначала соберите образ api. dvc.yaml описывает два этапа:
генерацию и обучение; outputs work/datasets и work/model отслеживаются DVC.
В Git коммитьте код, DVC-конфигурацию и dvc.lock. Если сдаёте только ссылку на
репозиторий без DVC remote, проверяющий восстановит синтетические данные и модель
через dvc repro. Для сдачи с готовыми артефактами добавьте разрешённый DVC remote
или приложите данные и модель отдельным архивом.

    docker compose --profile tools up -d mlflow

http://localhost:5000: эксперимент usb-drift-watch, два прогона (правило и
Isolation Forest), зарегистрированная обучаемая модель usb-isolation-forest.
Скрипт обучения подбирает порог Isolation Forest только на validation; test
не используется для выбора порога. В таблице на защиту указывайте реальные цифры
из work/model/results.json, в том числе если простое правило оказалось сильнее.
Метрики посчитаны на синтетическом тесте с доступным серийником и без окна
искусственной поломки логов, поэтому это не оценка качества на предприятии.

Архитектура: Python → Kafka → n8n → FastAPI → SQLite. API отдаёт /metrics →
Prometheus → Grafana. Git/DVC/MLflow отделены от потока. Автопереобучение,
кластер, пользовательская авторизация для API и реальный USB-сборщик не входят
в объём учебного прототипа. Симулируем уже нормализованные USB-события;
distinct_hosts_1h задаётся генератором, а не вычисляется по реальным логам.

## Чек-лист сдачи

1. Зафиксировать успешный пробег четырёх сценариев на видео.
2. Скриншоты: n8n workflow и Execution, панели Grafana, MLflow, dvc repro.
3. Репозиторий и записка 5–15 страниц: проблема, данные, модель, схема,
   эксперимент, реальные метрики, ограничения.
4. Презентация со схемой, результатами и сценарием дрейфа.

Проверка каркаса в облаке: tests/smoke.py проходит с готовыми локальными
Python-библиотеками, без Docker. Тест подставляет независимый расчёт расстояния
вместо Evidently и не запускает Kafka, n8n, Grafana, MLflow или DVC.
Полный прогон на Docker Desktop выполните перед тем, как записывать защиту.
