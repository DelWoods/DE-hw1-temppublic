# ДЗ-2. Слои хранилища и оркестрация в Apache Airflow

## Cравнение с hw_1

* Источник данных - api генератора сообщений из сэмпла данных, помещающегося в гит. Данные разделены на два потока, `messages` и `labels`. Первый только для добавления, второй для модерации
[src/source_api/](src/source_api/), [sample_data/](sample_data/) 
* Убрана Кафка как (окончательно) избыточная
* Оркестрация дагов через Airflow 2.10
* Преобразования через dbt
* Хранилище на Postgres 16

## Что полезное (осмысленное) в даге `toxicity_moderation`
* Реализует модерацию датасета для пользователоя (relabel и просмотр бинарных и мультикласс данных)
* В обучение после пайплайна не пойдут данные с пустой и некорректной разметкой / сообщениями
* Добавляется SCD2 версионирование разметки, что позволяет, например, откатиться к состоянию разметки, которая была YY/MM/DD - если что-то сделали неправильно / модель переобучилась, можно откатиться, делать A/B тесты по качеству модели на основе типов разметки, etc. 
* Тем самым, повышается надежность и контролируемость ml-разметки


## Как разделены слои получения данных и преобразований

1. `extract_messages`, `extract_labels` образаются api (генерируемых данных, из hw_1) и сохраняют unchanged
2. `check_raw` проверяет корректность батча, сам ничего не меняет, только останавливает run до тех пор пока не будут сделаны изменения
3. `dbt_build_ods`, `dbt_snapshot`, `dbt_build_dds`уже занимаются трансформом
4. `finalize_load_log` логи процессов

## Модули 
* DAG модерации [src/dags/toxicity_moderation.py](src/dags/toxicity_moderation.py) 
* Извлечение, проверки, журнал загрузок  [src/](src/) 
* dbt-модели, snapshot, тесты  [sql/dbt/](sql/dbt/) 
* Источник (API) и генератор данных  [src/source_api/](src/source_api/), [sample_data/](sample_data/) 
* DDL слоёв raw/meta | [sql/init/](sql/init/) 

Выбранный вариант: **инкрементальная загрузка + SCD2 + dbt**


## Архитектура и движение данных (визуализировано Клодом по сурсам)

```mermaid
flowchart LR
    subgraph SRC[source-api]
        M[/messages/]
        L[/labels/]
    end
    subgraph AF[Airflow DAG toxicity_moderation]
        E1[extract_messages] --> E2[extract_labels] --> C[check_raw] --> D1[dbt_build_ods] --> D2[dbt_snapshot] --> D3[dbt_build_dds] --> F[finalize_load_log]
    end
    subgraph PG[Postgres dwh]
        RM[(raw.messages)]
        RL[(raw.labels)]
        SM[stg.stg_messages]
        SL[stg.stg_labels]
        OM[(ods.messages)]
        OL[(ods.message_labels)]
        Q[(ods.quarantine)]
        S[(snapshots.message_labels_scd2)]
        H[dds.message_labels_hist]
        LOG[(meta.load_log)]
    end
    M --> RM --> SM --> OM
    L --> RL --> SL --> OL
    SM --> Q
    SL --> Q
    OM -. orphan check .-> OL
    OL --> S --> H
    F --> LOG
```

## Запуск

(с выключенным дз-1, т.к. общие порты)

```bash
git clone https://github.com/DelWoods/DE-hw1-temppublic.git && cd DE-hw1-temppublic/hw_2
cp .env.example .env
docker compose up -d --build
docker compose ps
```

Airflow: http://localhost:8080 
API: http://localhost:8002/docs

Чтобы включить DAG, и catchup последовательно выполнит 3 дня:
```bash
docker compose exec airflow-scheduler airflow dags unpause toxicity_moderation
docker compose exec airflow-scheduler airflow dags list-runs -d toxicity_moderation

# повтор одного пакета (тот же вход):
docker compose exec airflow-scheduler airflow tasks clear toxicity_moderation -s 2026-12-02 -e 2026-12-02 -y
# плохой день (ожидаемо failed на check_raw):
docker compose exec airflow-scheduler airflow dags trigger toxicity_moderation -e 2026-12-04
```

## Скриншоты 

Прогон с чистого состояния (`docker compose down -v`), шаги по порядку.

DAG снят с паузы, catchup загружает дни источника по очереди: 2026-12-01 уже успешен, 2026-12-02 выполняется (`max_active_runs=1`).

<figure>
  <img src="screenshots/dag-correctness.png" width="500">
</figure>

Все три дня загружены: в Grid слева три зелёных столбца, на Graph — цепочка из 7 задач.

<figure>
  <img src="screenshots/grid1.png" width="800">
</figure>

Event Log: задачи дня 2026-12-03 запускаются строго друг за другом — `extract_messages` → `extract_labels` → `check_raw` → `dbt_build_ods` ...

<figure>
  <img src="screenshots/grid2.png" width="800">
</figure>

API отдаёт записи за один день публикации (`total = 2020` за 2026-12-02); этот день и есть batch_id.

<figure>
  <img src="screenshots/what-batch-is.png" width="500">
</figure>

Журнал загрузок: какое окно взял каждый запуск и сколько записей вернул API.

<figure>
  <img src="screenshots/what-one-batch-is-query.png" width="500">
</figure>

Лог `check_raw` дня 2026-12-03: все правила пакета выполнены, нарушений 0.

<figure>
  <img src="screenshots/quality-check.png" width="500">
</figure>

До повтора: сколько строк в каждом слое, ключи уникальны (rows = keys), отпечаток содержимого raw по пакетам.

<figure>
  <img src="screenshots/before-rerun.png" width="650">
</figure>

Перезапускаем пакет 2026-12-02 целиком — тот же день, тот же вход; запуск снова успешен.

<figure>
  <img src="screenshots/replay.png" width="500">
</figure>

После повтора: все числа и отпечатки совпадают, дублей нет; изменился только счётчик попыток (`attempts = 2`).

<figure>
  <img src="screenshots/after-rerun.png" width="650">
</figure>

Запускаем «плохой» день 2026-12-04 (пустые ключи, `is_toxic = 7`). Данные получены, но `check_raw` падает, последующие задачи не выполняются, а причина записана в журнал загрузок.

<figure>
  <img src="screenshots/violation.png" width="650">
</figure>

Плохие записи дня 2026-12-03 не потеряны и не попали в ODS — они отложены в `ods.quarantine` с причиной.

<figure>
  <img src="screenshots/nonempty_quarantine.png" width="500">
</figure>

## Что можно улучшить
- Добавить `dbt source freshness` и алерты на `meta.load_log.status = 'failed'`
- Перейти на Airflow 3 и Cosmos (dbt-модели как отдельные задачи Airflow)