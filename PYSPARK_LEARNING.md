# PySpark — план изучения

Основан на [Palantir PySpark Style Guide](https://github.com/palantir/pyspark-style-guide).  
Темы выстроены от простых к сложным, с привязкой к твоему текущему уровню Python.

---

## Что нужно знать, чтобы читать PySpark-код

```python
import pyspark.sql.functions as F
from pyspark.sql import SparkSession, Window as W

spark = SparkSession.builder.appName("habits").getOrCreate()
df = spark.read.parquet("habits.parquet")
```

PySpark — это Python-обёртка над Apache Spark. Твой код запускается локально,
но Spark может распределить вычисления по кластеру. Поэтому ряд привычных
Python-паттернов здесь работает иначе или запрещён.

---

## Фаза 0 — можешь разобраться прямо сейчас

Темы из Style Guide, которые понятны с твоим текущим Python:

### 1. Выбор колонок

```python
# Плохо — df.colA создаёт привязку к конкретному датафрейму
df.select(F.lower(df.colA))

# Хорошо — строка работает в большинстве случаев (Spark 3.0+)
df.select(F.lower('colA'))

# Хорошо — F.col() явный и безопасный всегда
df.select(F.lower(F.col('colA')))
```

**Правило:** используй строки или `F.col()`, никогда `df.имяКолонки`.

---

### 2. `.alias()` вместо `.withColumnRenamed()`

```python
# Плохо
df.select('comments').withColumnRenamed('comments', 'num_comments')

# Хорошо
df.select(F.col('comments').alias('num_comments'))
```

---

### 3. Кастование типов в select

```python
# Плохо — добавляет шаг через withColumn
df.select('comments').withColumn('comments', F.col('comments').cast('double'))

# Хорошо — всё в одном месте
df.select(F.col('comments').cast('double'))
```

---

### 4. Пустые колонки — только `F.lit(None)`

```python
# Плохо — пустая строка не то же самое, что отсутствие значения
df.withColumn('foo', F.lit(''))
df.withColumn('foo', F.lit('NA'))

# Хорошо
df.withColumn('foo', F.lit(None))
```

---

### 5. Джойны — всегда указывай `how=`

```python
# Плохо — неясно, inner это или что-то другое
flights.join(aircraft, 'aircraft_id')
flights.join(aircraft, 'aircraft_id', 'inner')  # тоже плохо — позиционный аргумент

# Хорошо
flights.join(aircraft, 'aircraft_id', how='inner')
```

Ты уже знаешь `**kwargs` — именованные аргументы. Здесь ровно та же идея.

---

### 6. Никаких right join

```python
# Плохо — читается неестественно
aircraft.join(flights, 'aircraft_id', how='right')

# Хорошо — переворачиваем порядок и используем left
flights.join(aircraft, 'aircraft_id', how='left')
```

---

### 7. Комментарии — почему, а не что

```python
# Плохо — описывает что делает код (это и так видно)
# Cast the timestamp columns
for c in cols:
    df = df.withColumn(c, F.from_unixtime(F.col(c) / 1000).cast(TimestampType()))

# Хорошо — объясняет неочевидное решение
# Источник хранит даты как миллисекунды, несмотря на то что в документации написано "date"
for c in cols:
    df = df.withColumn(c, F.from_unixtime(F.col(c) / 1000).cast(TimestampType()))
```

---

## Фаза 1 — после первой недели практики

### 8. Select как контракт схемы

Select — это не просто "взять колонки". Это объявление структуры датафрейма.

**Правило:** в одном `.select()` — максимум одна функция на колонку плюс `.alias()`. Не смешивай простые колонки с агрегациями вперемешку.

```python
# Плохо — перемешано: простые колонки, агрегации, касты в произвольном порядке
aircraft.select(
    'aircraft_id',
    F.avg('staleness').alias('avg_staleness'),
    'aircraft_type',
    F.col('number_of_economy_seats').cast('long'),
    F.avg('flight_hours').alias('avg_flight_hours'),
    'operator_code',
)

# Хорошо — сначала простые колонки, потом касты, потом агрегации
aircraft.select(
    'aircraft_id',
    'aircraft_type',
    'operator_code',
    F.col('number_of_economy_seats').cast('long'),
    F.col('number_of_business_seats').cast('long'),
    F.avg('staleness').alias('avg_staleness'),
    F.avg('flight_hours').alias('avg_flight_hours'),
)
```

---

### 9. Цепочки — максимум 5 операций, разбивай по смыслу

```python
# Плохо — одна цепочка из разнородных операций
df = (
    df
    .select('a', 'b', 'c', 'key')
    .filter(F.col('a') == 'truthiness')
    .withColumn('boverc', F.col('b') / F.col('c'))
    .join(df2, 'key', how='inner')
    .join(df3, 'key', how='left')
    .drop('c')
)

# Хорошо — разбито на логические шаги
df = (
    df
    .select('a', 'b', 'c', 'key')
    .filter(F.col('a') == 'truthiness')
)

df = df.withColumn('boverc', F.col('b') / F.col('c'))

df = (
    df
    .join(df2, 'key', how='inner')
    .join(df3, 'key', how='left')
    .drop('c')
)
```

---

### 10. Многострочные выражения — скобки вместо `\`

```python
# Плохо — backslash хрупкий (пробел после \ ломает код)
df = df.filter(F.col('event') == 'executing')\
       .filter(F.col('has_tests') == True)\
       .drop('has_tests')

# Хорошо
df = (
    df
    .filter(F.col('event') == 'executing')
    .filter(F.col('has_tests') == True)
    .drop('has_tests')
)
```

---

### 11. Алиасы на датафреймы при коллизии имён в джойне

```python
# Плохо — переименовываем все колонки вручную
for col in columns:
    flights = flights.withColumnRenamed(col, 'flights_' + col)
    parking = parking.withColumnRenamed(col, 'parking_' + col)
flights = flights.join(parking, on='flight_code', how='left')

# Хорошо — даём алиас датафрейму, обращаемся через 'alias.column'
flights = flights.alias('flights')
parking = parking.alias('parking')
flights = flights.join(parking, on='flight_code', how='left')
flights = flights.select(
    F.col('flights.start_time').alias('flight_start_time'),
    F.col('parking.total_time').alias('client_parking_total_time'),
)
```

---

## Фаза 2 — после изучения итераторов и функций

### 12. Сложная логика — разбивать на именованные переменные

```python
# Плохо — одна нечитаемая строка
F.when(
    (F.col('prod_status') == 'Delivered') | (
        (F.datediff('deliveryDate_actual', 'current_date') < 0) &
        ((F.col('currentRegistration') != '') | (F.col('currentOperator') != ''))
    ),
    'In Service'
)

# Хорошо — каждое условие — переменная с говорящим именем
is_delivered = (F.col('prod_status') == 'Delivered')
delivery_date_passed = (F.datediff('deliveryDate_actual', 'current_date') < 0)
has_registration = (F.col('currentRegistration').rlike('.+'))
has_operator = ((F.col('originalOperator') != '') | (F.col('currentOperator') != ''))
is_active = (has_registration | has_operator)

F.when(is_delivered | (delivery_date_passed & is_active), 'In Service')
```

---

### 13. Выносить сложные трансформации в функции

```python
# Плохо — трансформации размазаны по файлу
customers = customers.select('a', 'b', 'c', 'key')
customers = customers.filter(F.col('a') == 'truthiness')
customers = customers.withColumn('boverc', F.col('b') / F.col('c'))
customers = customers.join(df2, 'key', how='inner')

# Хорошо — логика инкапсулирована в функцию
def enrich_customers(customers, df_to_join):
    customers = (
        customers
        .select('a', 'b', 'c', 'key')
        .filter(F.col('a') == 'truthiness')
    )
    customers = customers.withColumn('boverc', F.col('b') / F.col('c'))
    customers = customers.join(df_to_join, 'key', how='inner')
    return customers
```

---

## Фаза 3 — Window-функции (нужна практика с Spark)

### 14. Всегда задавай явный фрейм

Spark ведёт себя по-разному в зависимости от того, есть ли `orderBy` и задан ли фрейм.

```python
# Плохо — Spark сам решает что считать, результат непредсказуем
w = W.partitionBy('key')
w_ordered = W.partitionBy('key').orderBy('num')  # фрейм меняется незаметно

# Хорошо — фрейм задан явно
w_cumulative = W.partitionBy('key').orderBy('num').rowsBetween(W.unboundedPreceding, 0)
w_full = W.partitionBy('key').orderBy('num').rowsBetween(W.unboundedPreceding, W.unboundedFollowing)
```

---

### 15. Обрабатывай nulls в оконных функциях

```python
# Плохо — null в данных заражает весь результат
F.first('num').over(w_full)   # => все строки вернут None, если есть хоть один null

# Хорошо
F.first('num', ignorenulls=True).over(w_full)
F.last('num', ignorenulls=True).over(w_full)
```

---

### 16. Пустой `partitionBy()` → используй `.agg()`

```python
# Плохо — вся таблица схлопывается в одну партицию
w = W.partitionBy()
df.select(F.sum('num').over(w))

# Хорошо — явная агрегация
df.agg(F.sum('num').alias('sum'))
```

---

## Антипаттерны (знать чтобы избегать)

### 17. UDF — избегать

UDF (User Defined Function) — это Python-функция, зарегистрированная в Spark.
Проблема: Spark не может оптимизировать Python-код. Каждая строка сериализуется,
отправляется в Python-процесс и обратно. Это в 10–100 раз медленнее нативных функций.

```python
# Плохо
@F.udf(returnType=StringType())
def my_upper(s):
    return s.upper() if s else None

df.withColumn('name_upper', my_upper('name'))

# Хорошо — нативная функция Spark
df.withColumn('name_upper', F.upper('name'))
```

**Правило:** сначала ищи нативную функцию в `pyspark.sql.functions`. UDF — последний вариант.

---

### 18. `.dropDuplicates()` как костыль

Если тебе нужен `.dropDuplicates()` после джойна — это признак того, что ключи
джойна неуникальны. Лучше разобраться с данными, чем скрыть проблему.

---

## Вишлист

- **Упор на чтение плана запроса** — это более универсальный навык, чем любой диалект PySpark. Даёт понимание распределённых систем в целом (Spark, Hive, Trino, BigQuery — везде тот же принцип). Встраивать `.explain()` в каждое задание, где есть нетривиальная трансформация. Со временем учить читать план глубже: Exchange (shuffle), BroadcastHashJoin vs SortMergeJoin, predicate pushdown.

---

## Дорожная карта

| Тема | Статус | Нужный Python |
|---|---|---|
| Выбор колонок, alias, lit(None) | можно сейчас | строки, вызов функций |
| Джойны (how=, left вместо right) | можно сейчас | `**kwargs` — уже знаешь |
| Комментарии "почему" | можно сейчас | — |
| Select как схема | можно сейчас | — |
| Цепочки, скобки | можно сейчас | — |
| Alias на датафрейм | можно сейчас | — |
| Условия в переменных | можно сейчас | переменные — знаешь |
| Функции-трансформации | можно сейчас | функции — знаешь |
| Window functions | фаза 3 | нужна практика |
| UDF антипаттерн | любой момент | декораторы — знаешь |

---

## Задание 1 — Первые правила стиля

Посмотри на файл `spark_jobs/daily_habits_summary.py` (или создай его).

Напиши функцию `summarize_habits(df)`, которая:
1. Выбирает колонки `habit_id`, `name`, `completion_date` через строки (не `df.col`)
2. Фильтрует строки где `name` не пустой: `F.col('name') != ''`
3. Переименовывает `completion_date` в `date` через `.alias()` (не `.withColumnRenamed`)
4. Джойн с `df_names` по `habit_id` с явным `how='left'`

Всё — в двух цепочках, разбитых по смыслу (сначала выборка, потом джойн).
