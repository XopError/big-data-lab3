# Лабораторная работа №3: Hadoop HDFS + PySpark

## Что нужно
- Docker Desktop
- Файл `archive.zip` в корне проекта
- Свободное место и несколько ГБ RAM

## Запуск
```bash
docker compose up -d --build
docker compose logs -f lab

---

## 1. Как объяснить работу в двух словах

> «Я запустил Hadoop HDFS и PySpark внутри Docker-контейнера, чтобы не устанавливать Java, Hadoop и Spark вручную. Загрузил датасет MovieLens 100K в HDFS. С помощью PySpark прочитал файл `u.data`, посчитал распределение оценок 1–5 по всем фильмам и отдельно по своему фильму с ID 216. Результат сохранил в JSON в HDFS, затем скопировал его в папку проекта.»

Ваш ID:

```text
211 (группа) + 5 (номер в ведомости) = 216
```

---

## 2. Пошагово, что вы делали и зачем

### Шаг 1. Установили Docker Desktop

Docker — это инструмент, который запускает изолированную Linux-среду — контейнер. Внутри контейнера уже есть Hadoop, HDFS и PySpark. Поэтому не нужно отдельно ставить Java, Hadoop и Spark на Windows/macOS.

**Зачем:** чтобы окружение было одинаковым и не тратить время на ручную настройку.

---

### Шаг 2. Разобрали проект

В папке проекта были файлы:

- `Dockerfile` — описывает, как собрать образ: взять Hadoop, установить Python/PySpark, скопировать конфиги и стартовый скрипт.
- `compose.yaml` — описывает запуск контейнера: имя сервиса `lab`, порты `9870` и `9000`, папка проекта монтируется в `/workspace`, отдельный Docker-том для HDFS.
- `core-site.xml` — говорит Hadoop, что файловая система по умолчанию — это HDFS по адресу `hdfs://localhost:9000`.
- `hdfs-site.xml` — настраивает HDFS: одна копия блоков (`dfs.replication=1`), где хранить метаданные NameNode и данные DataNode, веб-интерфейс на `9870`.
- `start-lab3.sh` — стартовый скрипт: при первом запуске форматирует NameNode, запускает NameNode и DataNode, ждёт `Live datanodes (1)`, создаёт каталоги `/lab3/archive` и `/lab3/data`, пишет `[READY]`.
- `spark_lab3.py` — сама программа расчёта.

**Зачем:** `Dockerfile` и `compose.yaml` создают и запускают среду, XML-файлы настраивают HDFS, shell-скрипт поднимает HDFS, Python-скрипт считает статистику.

---

### Шаг 3. Запустили контейнер

```bash
docker compose up -d
docker compose logs -f lab
```

Дождались строки:

```text
[READY] HDFS is running and ready at hdfs://localhost:9000
```

Проверили:

```bash
docker compose ps
docker compose exec -T lab hdfs dfsadmin -report
```

В отчёте должно быть `Live datanodes (1)`. Это значит, что DataNode подключился к NameNode и HDFS готова принимать данные.

**Зачем:** пока HDFS не готова, Spark не сможет читать и писать файлы.

---

### Шаг 4. Скачали и распаковали датасет

Положили `ml-100k.zip` в корень проекта рядом с `compose.yaml`.

Распаковали внутри контейнера:

```bash
docker compose exec -T lab python3 -m zipfile -e /workspace/ml-100k.zip /workspace
```

Здесь важное различие:

- `/workspace/...` — это обычная папка проекта на вашем компьютере, которую контейнер видит через монтирование.
- `/lab3/...` — это путь внутри HDFS.

**Зачем:** распаковка нужна, чтобы получить файлы `u.data` и `u.item`. Команда `python3`, а не `python`, потому что в контейнере была доступна именно `python3`.

---

### Шаг 5. Загрузили данные в HDFS

```bash
docker compose exec -T lab hdfs dfs -put -f /workspace/ml-100k.zip /lab3/archive/
docker compose exec -T lab hdfs dfs -put -f /workspace/ml-100k/u.data /lab3/data/
docker compose exec -T lab hdfs dfs -put -f /workspace/ml-100k/u.item /lab3/data/
```

Проверили:

```bash
docker compose exec -T lab hdfs dfs -ls -R /lab3
```

Должны быть видны:

```text
/lab3/archive/ml-100k.zip
/lab3/data/u.data
/lab3/data/u.item
```

Проверили количество строк:

```bash
docker compose exec -T lab sh -c 'hdfs dfs -cat /lab3/data/u.data | wc -l'
```

Должно быть `100000`.

**Зачем:** по заданию данные должны лежать в HDFS, а Spark должен читать их оттуда, а не из локальной папки.

---

### Шаг 6. Запустили PySpark-программу

```bash
docker compose exec -T lab spark-submit --master "local[2]" --driver-memory 1g /workspace/spark_lab3.py 216
```

Что означает команда:

- `spark-submit` — запуск Spark-приложения.
- `--master "local[2]"` — Spark работает локально внутри контейнера в два рабочих потока.
- `--driver-memory 1g` — выделяем драйверу 1 ГБ памяти.
- `/workspace/spark_lab3.py` — файл программы.
- `216` — ваш ID фильма, передаётся как аргумент.

---

### Шаг 7. Что делает `spark_lab3.py`

Кратко по коду:

1. Создаёт `SparkSession` — точку входа в Spark.
2. Задаёт схему данных: `user_id`, `movie_id`, `rating`, `timestamp`.
3. Читает HDFS-файл:

   ```text
   hdfs://localhost:9000/lab3/data/u.data
   ```

   с разделителем табуляция.

4. Считает `rat_all`: группирует все оценки по `rating` и считает количество:

   ```python
   ratings.groupBy("rating").count()
   ```

5. Считает `rat_film`: сначала фильтрует строки по `movie_id == 216`, затем группирует по `rating` и считает количество.
6. Преобразует результаты в список из пяти чисел строго в порядке оценок `1, 2, 3, 4, 5`. Если какой-то оценки нет, подставляет `0`.
7. Создаёт маленький DataFrame с полями `rat_film` и `rat_all`.
8. Записывает результат в HDFS:

   ```text
   /lab3/output
   ```

   в формате JSON, с `coalesce(1)` — чтобы получился один `part-*.json`, и `mode("overwrite")` — чтобы можно было перезапускать.

**Зачем:** это и есть суть лабораторной — агрегировать оценки по всем фильмам и по конкретному фильму.

---

### Шаг 8. Посмотрели и забрали JSON

Посмотрели результат в HDFS:

```bash
docker compose exec -T lab hdfs dfs -cat "/lab3/output/part-*.json"
```

Скопировали в папку проекта:

```bash
docker compose exec -T lab rm -f /workspace/result.json
docker compose exec -T lab hdfs dfs -getmerge /lab3/output /workspace/result.json
```

Проверили красиво:

```bash
docker compose exec -T lab python3 -m json.tool /workspace/result.json
```

**Зачем:** `part-*.json` лежит в HDFS, а `result.json` — уже обычный файл в папке проекта, который удобно показать преподавателю.

---

## 3. Ключевые моменты, которые надо помнить

- **Docker** — изолированная среда, чтобы Hadoop и Spark одинаково работали на Windows и macOS.
- **HDFS** — распределённая файловая система Hadoop. NameNode хранит метаданные, DataNode — блоки данных.
- **`dfs.replication=1`** — одна копия блоков, для учебного одного контейнера достаточно.
- **`/workspace`** — локальная папка проекта внутри контейнера.
- **`/lab3/...`** — путь в HDFS.
- **PySpark** — Python-интерфейс к Spark.
- **`groupBy("rating").count()`** — считает, сколько раз встретилась каждая оценка.
- **`filter(movie_id == 216)`** — оставляет только ваш фильм.
- **`collect()`** — забирает маленький агрегированный результат (до 5 строк) в Python.
- **`coalesce(1)`** — один итоговый part-файл.
- **`mode("overwrite")`** — перезаписать старый результат.
- **`getmerge`** — склеить part-файлы из HDFS в один локальный файл.

---

## 4. 10 теоретических вопросов преподавателя

### 1. Что такое Docker и зачем он здесь нужен?

Docker запускает контейнер — изолированную Linux-среду. Внутри уже есть Hadoop, HDFS и PySpark. Это позволяет не устанавливать и не настраивать Java, Hadoop и Spark вручную на Windows/macOS и получить одинаковое окружение.

### 2. Что такое HDFS?

HDFS — распределённая файловая система Hadoop. NameNode хранит метаданные: какие файлы есть, на какие блоки они разбиты. DataNode хранит сами блоки данных. В учебной работе всё работает в одном контейнере, но логика та же.

### 3. Чем `/workspace` отличается от `/lab3`?

`/workspace` — это папка проекта на компьютере, смонтированная в контейнер. `/lab3` — это путь внутри HDFS. Это разные файловые системы. Датасет мы распаковали в `/workspace`, а затем загрузили в HDFS через `hdfs dfs -put`.

### 4. Что такое PySpark?

PySpark — Python-интерфейс к Apache Spark. Он позволяет писать программы обработки данных на Python, а вычисления выполняет Spark.

### 5. Что делает `groupBy("rating").count()`?

Группирует строки по значению оценки и считает количество строк в каждой группе. То есть сколько раз встретилась оценка 1, сколько раз 2 и так далее.

### 6. Почему `rat_all` в сумме даёт 100000?

Потому что в стандартном MovieLens 100K ровно 100000 оценок. `rat_all` — это распределение всех оценок по значениям 1–5, поэтому сумма пяти чисел равна общему числу оценок.

### 7. Почему в `rat_film` может быть 0?

Потому что для вашего фильма может не быть какой-то оценки. Например, фильму не ставили единиц. Тогда в списке на месте оценки 1 будет 0. Также все нули могут быть, если выбран неправильный ID фильма.

### 8. Зачем нужен `collect()`?

`collect()` забирает результат вычислений из Spark в Python. Здесь это безопасно, потому что после `groupBy("rating")` остаётся максимум 5 строк. Для больших данных `collect()` опасен, потому что может не хватить памяти драйвера.

### 9. Что такое `coalesce(1)`?

`coalesce(1)` говорит Spark собрать результат в один раздел, чтобы при записи получился один `part-*.json`, а не несколько. Это удобно для проверки лабораторной.

### 10. Что такое `spark-submit --master "local[2]"`?

`spark-submit` запускает Spark-приложение. `local[2]` означает локальный режим внутри контейнера с двумя рабочими потоками. Это не два отдельных компьютера, а два потока в одном процессе.

---

## 5. 10 практических вопросов / требований преподавателя

### 1. Покажите, что контейнер запущен

```bash
docker compose ps
```

Должен быть запущен сервис `lab`.

### 2. Покажите, что HDFS здорова и DataNode подключён

```bash
docker compose exec -T lab hdfs dfsadmin -report
```

В выводе должно быть `Live datanodes (1)`.

### 3. Покажите, что данные лежат в HDFS

```bash
docker compose exec -T lab hdfs dfs -ls -R /lab3
```

Должны быть видны `/lab3/archive/ml-100k.zip`, `/lab3/data/u.data`, `/lab3/data/u.item`.

### 4. Покажите, сколько строк в `u.data`

```bash
docker compose exec -T lab sh -c 'hdfs dfs -cat /lab3/data/u.data | wc -l'
```

Должно быть `100000` для стандартного MovieLens 100K.

### 5. Запустите расчёт для своего ID

```bash
docker compose exec -T lab spark-submit --master "local[2]" --driver-memory 1g /workspace/spark_lab3.py 216
```

В выводе будут `rat_film`, `rat_all`, `TOTAL: 100000`.

### 6. Покажите JSON в HDFS

```bash
docker compose exec -T lab hdfs dfs -cat "/lab3/output/part-*.json"
```

Там будет объект с полями `rat_film` и `rat_all`.

### 7. Получите `result.json` в папку проекта

```bash
docker compose exec -T lab rm -f /workspace/result.json
docker compose exec -T lab hdfs dfs -getmerge /lab3/output /workspace/result.json
```

### 8. Покажите JSON красиво

```bash
docker compose exec -T lab python3 -m json.tool /workspace/result.json
```

### 9. Перезапустите расчёт и объясните `mode("overwrite")`

```bash
docker compose exec -T lab spark-submit --master "local[2]" --driver-memory 1g /workspace/spark_lab3.py 216
```

`mode("overwrite")` позволяет перезаписать старый `/lab3/output`, иначе Spark может пожаловаться, что путь уже существует.

### 10. Остановите и снова запустите контейнер, сохранив HDFS

```bash
docker compose down
docker compose up -d
docker compose logs --tail=30 lab
```

И объясните: `docker compose down` без `-v` сохраняет Docker-том с HDFS. Нельзя делать `down -v`, если нужно сохранить данные.

---

## 6. Короткая фраза для защиты

> «Docker дал мне готовую среду с Hadoop и PySpark. Я загрузил MovieLens 100K в HDFS. PySpark прочитал `u.data`, сгруппировал оценки по значению и посчитал распределение по всем фильмам и отдельно по фильму 216. Результат в формате JSON записал в HDFS, затем через `getmerge` забрал в `result.json`. Порядок в массивах — строго 1, 2, 3, 4, 5; если оценки нет, стоит 0.»
