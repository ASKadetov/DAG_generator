## 🛠 Airflow DAG Generator (SQL & Python)

Проект для автоматической генерации Airflow DAG’ов из .sql и .py скриптов на основе метаданных.


## 🚀 Основная идея

Ты кладёшь скрипты в папку scripts/
→ генератор автоматически:

  * парсит метаданные

  * валидирует код

  * создаёт DAG

  * не перегенерирует DAG без изменений благодаря хэшированию текста скрипта

  * безопасно публикует DAG только если он валиден

## 📁 Структура проекта
  * dags/ - Финальные DAG-файлы (подхватываются Airflow)
  * tmp_dags/ - Временные DAG (перед валидацией)
  * scripts/ - Исходные .sql и .py скрипты
  *  templates/ - Jinja2 шаблоны DAG'ов
    *  sql_template.j2
    *  python_template.j2
  * dag_generator.py - Основной генератор DAG
  * docker-compose.yml
  * logs/                # Логи Airflow
  * README.md

## ⚙️ Как это работает
### 1️⃣ Генератор (dag_generator.py)

Работает в отдельном контейнере и:

  * раз в POLL_INTERVAL секунд:
    * сканирует папку scripts/
    * обрабатывает .sql и .py

  * валидирует:
    * метаданные
    * синтаксис

  * генерирует DAG во временную папку tmp_dags/

  * компилирует .py

  * только после этого переносит в dags/

  * Если есть ошибка — DAG не появится.

### 2️⃣ Метаданные
#### 📄 SQL
/*
schedule_interval: @daily
start_time: 05:00
order: sequential
*/

  * schedule_interval — обязателен
  * start_time — обязателен
  * order — опционально (sequential / parallel)

#### 🐍 Python

Используется docstring файла:

"""
schedule_interval: @daily
start_time: 04:00
"""

### 3️⃣ Логика
#### 📄 SQL
  * SQL разбивается на задачи по keyword-командам и ';'

  * keyword-команды задаются в скрипте:
    * SELECT
    * CREATE
    * ALTER
    * и тд.

  * Если команда не закрыта ';' — файл пропускается

  * Один SQL-скрипт → несколько task’ов в DAG

#### 🐍 Python
  * Python разбивается на задачи по def

  * Каждая def - отдельная task

  * Один .py скрипт → несколько task’ов в DAG