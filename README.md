# TMDB Data Analysis

Учебный проект по сбору, обработке и анализу данных о фильмах с использованием [The Movie Database (TMDB)](https://www.themoviedb.org/).

Основные части проекта:

1. **Collection** — получение информации о фильмах через TMDB API.
2. **Preparation** — очистка, нормализация и дедупликация данных с помощью PySpark.
3. **Storage** — загрузка обработанных данных в MongoDB.
4. **Analysis** — аналитика данных с помощью Python, Pandas и MongoDB Aggregation Framework.

## 1. Технологии

- Python
- TMDB API
- MongoDB 6.0
- Docker и Docker Compose
- Apache Spark / PySpark
- Pandas
- Matplotlib
- PyMongo

## 2. Структура проекта

```text
tmdb-data-analysis/
├── src/
│   ├── collector/
│   │   └── tmdb_collector.py
│   ├── preparation/
│   │   └── tmdb_clean_load.py
│   ├── analysis/
│   │   └── coproduction_analysis.py
│   └── visualization/
├── data/                       # Исходные данные (не хранится в Git)
├── reports/
│   ├── charts/                 # Сгенерированные графики
│   └── tables/                 # Результаты аналитики в CSV
├── cleaning_reports/           # Отчёты очистки данных
├── .env.example                # Шаблон переменных окружения
├── .gitignore
├── docker-compose.yml
├── dockerfile.pipeline
├── dockerfile.web
├── requirements.txt
└── README.md
```

## 3. Требования

Перед началом работы установите:

- Python 3.10 или новее;
- Docker;
- Docker Compose (плагин `docker compose`);
- Git.

Для сбора данных также потребуется Read Access Token от TMDB.

## 4. Установка проекта

### Шаг 1. Клонирование репозитория

```bash
git clone https://github.com/polcanel/tmdb-data-analysis.git
cd tmdb-data-analysis
```

### Шаг 2. Создание виртуального окружения Python

Linux / macOS:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Windows (PowerShell):

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

### Шаг 3. Установка зависимостей

```bash
pip install -r requirements.txt
```

## 5. Настройка окружения

Создайте локальный файл `.env` на основе шаблона:

```bash
cp .env.example .env
```

Откройте `.env` и заполните необходимые параметры:

```env
# TMDB API Read Access Token
TMDB_TOKEN=YOUR_TMDB_READ_ACCESS_TOKEN

# MongoDB connection for local Python scripts
MONGO_URI=mongodb://localhost:27017
```

Получить TMDB Read Access Token можно в настройках API своего аккаунта TMDB.

**Важно:**
- Не публикуйте свой `.env` и не добавляйте его в Git.
- Файл `.env.example` предназначен для передачи шаблона настроек другим участникам.
- Для запуска только аналитического модуля TMDB-токен не требуется, если база MongoDB уже заполнена.

## 6. Запуск MongoDB

MongoDB запускается в Docker-контейнере.

Из корневой директории проекта выполните:

```bash
docker compose up -d mongo
```

Проверить состояние контейнера:

```bash
docker compose ps
```

MongoDB будет доступна локально по адресу:

```text
mongodb://localhost:27017
```

Используемая база данных:

```text
tmdb_coursework
```

Коллекция:

```text
movies_clean
```

## 7. Сбор данных из TMDB

Этот этап нужен, если вы хотите самостоятельно получить исходный датасет.

Убедитесь, что в `.env` указан действительный `TMDB_TOKEN`.

Для тестового сбора небольшого количества данных:

```bash
python src/collector/tmdb_collector.py collect --mode pilot
```

В режиме `pilot` сборщик получает ограниченное количество фильмов на каждый год.

Для полного сбора данных:

```bash
python src/collector/tmdb_collector.py collect --mode full
```

Сборщик сохраняет результаты в директорию `data/`:

- `movies.jsonl` — полученные данные о фильмах;
- `errors.jsonl` — информация об ошибках;
- `runs.jsonl` — история запусков;
- `summary.json` — итоговая статистика сбора.

Сборщик поддерживает продолжение ранее прерванной загрузки: уже полученные фильмы повторно не загружаются.

Обратите внимание, что сбор может занять продолжительное время. Выборка формируется с использованием фильтров TMDB, поэтому её нельзя считать полностью репрезентативной для всего мирового кинематографа.

## 8. Очистка данных и загрузка в MongoDB

После сбора данных убедитесь, что существует файл:

```text
data/movies.jsonl
```

Запустите обработку через Docker Compose:

```bash
docker compose run --build --rm pipeline
```

В процессе выполнения PySpark:

- проверяет и очищает исходные записи;
- нормализует поля фильмов;
- обрабатывает информацию о странах производства;
- удаляет дубликаты;
- формирует отчёт об обработке;
- загружает подготовленные документы в MongoDB.

После успешного выполнения данные будут доступны в:

```text
Database:   tmdb_coursework
Collection: movies_clean
```

## 9. Запуск аналитического модуля

Для выполнения аналитики необходима запущенная MongoDB с заполненной коллекцией `movies_clean`.

Убедитесь, что виртуальное окружение Python активировано и MongoDB работает.

Запустите модуль из корневой директории проекта:

```bash
python -m src.analysis.coproduction_analysis
```

Модуль выполняет анализ международного совместного производства фильмов.

В частности, рассчитываются:

- общая статистика по фильмам и международным копродукциям;
- динамика копродукций по годам;
- наиболее распространённые пары стран-производителей;
- динамика сотрудничества между странами по десятилетиям;
- распределение копродукций по количеству стран-участниц.

Также выполняются проверки согласованности результатов.

### Результаты работы

После успешного запуска результаты сохраняются в директории `reports/`.

**Графики (`reports/charts/`):**

| Файл | Содержание |
|---|---|
| `coproductions_by_year.png` | Количество копродукций по годам |
| `coproduction_share_by_year.png` | Доля копродукций по годам |
| `top_country_pairs.png` | Самые распространённые пары стран |
| `country_count_distribution.png` | Распределение по количеству стран |

**Таблицы (`reports/tables/`):**

| Файл | Содержание |
|---|---|
| `yearly_statistics.csv` | Годовая статистика |
| `top_country_pairs.csv` | Рейтинг пар стран |
| `country_pairs_by_decade.csv` | Динамика пар стран по десятилетиям |
| `country_count_distribution.csv` | Распределение по количеству стран |

Графики можно просматривать как изображения, а CSV-файлы — открывать в Excel, LibreOffice Calc или других программах для работы с таблицами.

## 10. Остановка MongoDB

Чтобы остановить контейнер MongoDB:

```bash
docker compose stop mongo
```

Чтобы остановить и удалить контейнеры проекта:

```bash
docker compose down
```

Данные MongoDB хранятся в Docker volume и сохраняются после обычной остановки контейнера.

**Не используйте `docker compose down -v` без необходимости:** эта команда удалит также именованные тома, включая сохранённые данные MongoDB.

## 11. Возможные проблемы

**Ошибка подключения к MongoDB**

Проверьте, запущен ли контейнер:

```bash
docker compose ps
```

Если MongoDB остановлена:

```bash
docker compose up -d mongo
```

Также проверьте параметр `MONGO_URI` в `.env`.

**Ошибка TMDB_TOKEN**

Убедитесь, что в `.env` указан действительный TMDB Read Access Token.

**Не найден файл `data/movies.jsonl`**

Перед запуском этапа очистки необходимо выполнить сбор данных из TMDB либо поместить подготовленный `movies.jsonl` в директорию `data/`.

**Ошибка отсутствующих Python-библиотек**

Проверьте, активировано ли виртуальное окружение, и повторно выполните:

```bash
pip install -r requirements.txt
```

---

## Примечание

Проект предназначен для учебных и исследовательских целей.

Данные предоставляются The Movie Database (TMDB). При использовании API необходимо соблюдать условия использования и ограничения сервиса.
