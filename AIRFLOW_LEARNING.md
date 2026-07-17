# Программа освоения Apache Airflow DAGs

Гайд: The Ultimate Guide to Apache Airflow DAGs (Astronomer, обновлён для Airflow 2.10)

---

## Что такое Airflow в двух словах

Airflow — это инструмент для написания автоматических пайплайнов обработки данных на Python.
Пайплайн описывается как **DAG** (Directed Acyclic Graph) — набор задач с зависимостями между ними.
Каждая задача делает одно дело: скачать данные, обработать, загрузить в базу.
DAG запускается по расписанию или при обновлении данных.

---

## Фаза 0 — Уже знаешь → Сразу понимаешь в Airflow

Ты уже прошёл декораторы, `*args`/`**kwargs`, классы и исключения. Эти темы напрямую
используются в самом сердце Airflow — **TaskFlow API**.

### Декораторы → `@task` и `@dag`

Ты знаешь: `@decorator` над `def` — это `func = decorator(func)`. Wrapper оборачивает функцию.

В Airflow ровно та же механика:

```python
from airflow.decorators import dag, task
from pendulum import datetime

@dag(
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,          # best practice: всегда False, иначе Airflow «добегает»
)                           # все пропущенные запуски с start_date
def my_dag():

    @task
    def extract():
        return {"habit_id": 1, "name": "Бег"}

    @task
    def load(record: dict):
        print(f"Загружаю: {record['name']}")

    load(extract())         # зависимость определяется автоматически

my_dag()                    # обязательно вызвать, иначе DAG не зарегистрируется
```

**Почему `my_dag()` нужно вызывать** — ты уже знаешь: `@dag` — это декоратор, он
возвращает wrapper. Вызов `my_dag()` запускает wrapper, который регистрирует DAG в Airflow.
Не вызовешь — DAG не появится. Тот же принцип, что с твоим `add_completion = wrapper`.

---

### `*args` / `**kwargs` → универсальность декораторов Airflow

Ты знаешь, что `wrapper(*args, **kwargs)` позволяет декоратору работать с любой функцией.
В Airflow это используется постоянно: `@task` принимает параметры через `**kwargs`,
а задачи передают данные через аргументы:

```python
@task(retries=2, retry_delay=timedelta(minutes=5))   # kwargs в декоратор
def load(record: dict):                               # args в функцию-задачу
    ...
```

---

### Классы и `__init__` → Operators (традиционный синтаксис)

Ты знаешь: `PythonOperator(task_id="...", python_callable=func)` — это создание объекта класса.
Параметры передаются в `__init__`. Это традиционный способ создавать задачи без декораторов:

```python
from airflow.operators.python import PythonOperator

def _load(record):
    print(record)

load_task = PythonOperator(
    task_id="load_habit",
    python_callable=_load,
)
```

---

### `raise` / `isinstance` → валидация входных данных в задачах

Ты знаешь: `raise ValueError` сигнализирует об ошибке, `isinstance` проверяет тип.
В задачах Airflow это используется для валидации данных перед обработкой:

```python
@task
def validate_and_load(record: dict):
    if not isinstance(record, dict):
        raise ValueError(f"Ожидался dict, получен {type(record)}")
    if "habit_id" not in record:
        raise KeyError("Поле habit_id обязательно")
    # дальше загружаем
```

Если задача бросает исключение — Airflow помечает её как `failed` и (при настройке `retries`)
пробует снова автоматически.

---

## Фаза 1 — Базовые практики (доступны тебе сейчас)

Каждый пункт: **практика Airflow** + **Python, который за ней стоит** (уже знаешь).

---

### 1. Atomicity — одна задача = одно действие

**Практика:** Каждая задача в DAG делает ровно один шаг: extract, transform или load.
Не пиши ETL в одну функцию. Это даёт наблюдаемость: видно, на каком шаге упало.
При перезапуске Airflow повторяет только упавшую задачу, а не всё с нуля.

**Python:** Просто хорошее проектирование функций — одна функция, одна ответственность.
Декоратор `@task` превращает любую Python-функцию в задачу.

```python
@task
def extract_habits():
    # только достаём данные
    return [{"habit_id": 1, "name": "Бег", "completions": 5}]

@task
def compute_streak(habits: list):
    # только считаем
    return [{"name": h["name"], "streak": h["completions"]} for h in habits]

@task
def save_report(streaks: list):
    # только сохраняем
    print(streaks)
```

---

### 2. Избегай top-level кода

**Практика:** Airflow парсит все файлы DAGов каждые 30 секунд. Весь код вне задач
выполняется при каждом парсе. Тяжёлый код наверху файла замедляет Airflow.

**ПЛОХО:**
```python
import requests
data = requests.get("http://api.example.com/habits")  # запрос при каждом парсе!

@dag(...)
def bad_dag():
    @task
    def process():
        ...
```

**ХОРОШО:** Переноси тяжёлые импорты и вызовы внутрь задач:
```python
@dag(...)
def good_dag():
    @task
    def fetch_habits():
        import requests                               # импорт внутри задачи
        return requests.get("http://api.example.com/habits").json()
```

**Python:** Ты уже знаешь, что `import` можно писать где угодно в Python, не только
наверху файла. В Airflow это важная практика — ленивые импорты внутри функций.

---

### 3. Всегда задавай базовые параметры DAG

**Практика:** Каждый DAG должен иметь `dag_id`, `start_date`, `schedule`, `catchup=False`.

```python
@dag(
    start_date=datetime(2024, 1, 1),   # дата в прошлом, с которой начинается расписание
    schedule="@daily",                 # или cron: "0 9 * * *" = каждый день в 9:00
    catchup=False,                     # не перезапускать все пропущенные с start_date
)
def habit_analytics_dag():
    ...
```

`catchup=True` (дефолт) опасен: если поставить `start_date=datetime(2020, 1, 1)`,
Airflow попытается запустить DAG за каждый день с 2020 года.

**Python:** `datetime` из библиотеки `pendulum` — обычный объект с датой. Ничего нового.

---

### 4. Задай зависимости между задачами явно

**Практика:** В Airflow три способа задать зависимости. Гайд рекомендует выбрать один и не мешать:

```python
# Способ 1: оператор >> (рекомендуется для простых цепочек)
extract_task >> transform_task >> load_task

# Способ 2: функция chain() (рекомендуется когда задачи в списках)
from airflow.models.baseoperator import chain
chain(extract_task, transform_task, load_task)

# Способ 3: TaskFlow — зависимость выводится автоматически из аргументов
data = extract()
result = transform(data)
load(result)
```

**Python:** `>>` — это перегруженный оператор (dunder `__rshift__`). Классы операторов
в Airflow определяют, что значит `task1 >> task2`. Это продвинутое ООП — мы к этому придём.

---

### 5. Настрой автоматические повторы (`retries`)

**Практика:** Задачи могут падать по сети, конкурентным блокировкам в БД, временным сбоям.
Повторы делают пайплайн устойчивым:

```python
from datetime import timedelta

@task(retries=3, retry_delay=timedelta(minutes=5))
def load_to_database(data):
    # если упадёт — Airflow повторит 3 раза с задержкой 5 минут
    ...

# Или на уровне всего DAG:
@dag(
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    ...
)
def my_dag():
    ...
```

**Python:** `timedelta` — объект из стандартной библиотеки `datetime`.
`timedelta(minutes=5)` создаёт объект «5 минут».

---

### 6. Передача данных между задачами через XCom (маленькие данные)

**Практика:** В TaskFlow API `return` из одной задачи автоматически передаётся как
аргумент в следующую через XCom (cross-communication, хранилище в метабазе Airflow).
XCom — только для маленьких данных: метаданные, строки, числа, небольшие словари.
Не передавай DataFrame или файлы — это сломает базу.

```python
@task
def compute_stats(habits: list) -> dict:
    return {"total": len(habits), "max_streak": max(h["streak"] for h in habits)}

@task
def send_report(stats: dict):
    print(f"Всего привычек: {stats['total']}, рекорд стрика: {stats['max_streak']}")

send_report(compute_stats(habits_data))
```

**Python:** Просто `return` из функции. В TaskFlow — Airflow автоматически сериализует
возвращаемое значение в JSON и сохраняет. При вызове следующей задачи — десериализует.

---

## Фаза 2 — Практики среднего уровня

Для этих практик нужны темы, которые у нас запланированы: `super()`, наследование,
контекстные менеджеры (`with`), type hints.

---

### 7. Традиционный синтаксис: `with DAG(...)` — контекстный менеджер

**Python, которого не хватает:** `with` statement / контекстные менеджеры.
`with open("file") as f:` — ты, скорее всего, видел. `DAG` работает так же.

**Практика:**
```python
from airflow import DAG
from airflow.operators.python import PythonOperator
from pendulum import datetime

with DAG(
    dag_id="habit_tracker_dag",
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:
    extract = PythonOperator(task_id="extract", python_callable=lambda: [])
    load = PythonOperator(task_id="load", python_callable=lambda x: x, op_args=[extract.output])
    extract >> load
```

**Что нужно изучить:** протокол `__enter__` / `__exit__`, как работает `with`.
Это откроет понимание традиционного синтаксиса Airflow.

---

### 8. Type hints в задачах

**Python, которого не хватает:** аннотации типов (`x: int`, `def f() -> str:`).

**Практика:** В Airflow type hints — не просто документация. TaskFlow использует их,
чтобы правильно сериализовать и десериализовать XCom. Например, `-> dict` говорит
Airflow сохранить как JSON-объект, а не строку.

```python
@task
def compute_stats(habits: list[dict]) -> dict:   # аннотируй аргументы и return
    return {"count": len(habits)}
```

**Что нужно изучить:** базовый синтаксис аннотаций: `str`, `int`, `list`, `dict`,
`list[str]`, `Optional[str]`. Это несложно и открывает читаемость всего Airflow-кода.

---

### 9. Кастомный оператор через наследование

**Python, которого не хватает:** `super()`, наследование классов.

**Практика:** Если стандартного оператора нет — создаёшь свой, наследуясь от `BaseOperator`.
Это паттерн Modularity из гайда: вынести повторяющийся код в переиспользуемый оператор.

```python
from airflow.models.baseoperator import BaseOperator

class HabitStatsOperator(BaseOperator):
    def __init__(self, habit_id: int, **kwargs):
        super().__init__(**kwargs)   # передаём task_id, retries и т.д. в BaseOperator
        self.habit_id = habit_id

    def execute(self, context):      # основной метод — Airflow вызывает его при запуске
        print(f"Считаю статистику для привычки {self.habit_id}")
        return {"habit_id": self.habit_id, "streak": 5}

# Использование в DAG:
stats_task = HabitStatsOperator(task_id="habit_stats", habit_id=42)
```

**Что нужно изучить:** `super().__init__(**kwargs)` — почему нужен `super()`, что такое
`**kwargs` при передаче в родительский класс (ты уже знаешь `**kwargs`, нужен только `super()`).

---

### 10. Task Groups — визуальная организация сложных DAGов

**Python, которого не хватает:** вложенные функции с декораторами, `with` statement.

**Практика:** Группы задач позволяют визуально объединить связанные задачи в UI.
Полезно когда в DAG десятки задач — по таблице, по модели ML, по команде.

```python
from airflow.decorators import task_group

@task_group(group_id="analytics")
def analytics_group():
    @task
    def compute_streaks():
        return [1, 3, 7]

    @task
    def compute_completion_rate():
        return 0.75

    streaks = compute_streaks()
    rate = compute_completion_rate()
    return {"streaks": streaks, "rate": rate}

result = analytics_group()
save_report(result)
```

**Что нужно изучить:** вложенные функции (ты уже писал wrapper внутри decorator),
и `with TaskGroup(...) as tg:` контекстный менеджер.

---

## Фаза 3 — Продвинутые практики

Эти темы требуют более глубокого Python: генераторы/итераторы, async, тесты.

---

### 11. Dynamic Task Mapping — количество задач определяется в рантайме

**Python, которого не хватает:** итераторы, `yield`, `list comprehensions`.

**Практика:** Вместо того чтобы делать top-level код для определения количества задач
(антипаттерн!), используй `.expand()`. Airflow создаёт одну задачу на каждый элемент списка
прямо во время выполнения DAG.

```python
@task
def get_habit_ids() -> list[int]:
    return [1, 2, 3, 42, 99]   # список берётся из БД в рантайме

@task
def compute_stats_for_habit(habit_id: int) -> dict:
    return {"habit_id": habit_id, "streak": habit_id * 2}

habit_ids = get_habit_ids()
compute_stats_for_habit.expand(habit_id=habit_ids)   # создаст 5 задач автоматически
```

**Что нужно изучить:** как работает `.expand()` внутри (маппинг по итерируемому),
понимание `list` как итератора. Не нужен продвинутый `yield` — достаточно понять итерацию.

---

### 12. Sensors — ожидание внешних условий

**Python, которого не хватает:** наследование, `yield` (для deferrable), `True`/`False` как флаги.

**Практика:** Сенсор — особый оператор, который проверяет условие и ждёт пока оно выполнится.
Например: ждёт появления файла в S3, ответа API, появления данных в таблице.

```python
from airflow.decorators import task
from airflow.sensors.base import PokeReturnValue

@task.sensor(poke_interval=60, timeout=3600, mode="reschedule")
def wait_for_habits_data() -> PokeReturnValue:
    # проверяем условие
    data_ready = check_if_data_is_ready()
    return PokeReturnValue(is_done=data_ready, xcom_value={"status": "ready"})
```

**Best practices сенсоров из гайда:**
- Всегда задавай `timeout` — дефолт 7 дней, это слишком много
- Используй `mode="reschedule"` для долгих ожиданий — освобождает worker slot
- Используй `mode="poke"` если ждёшь меньше 5 минут
- Предпочитай deferrable operators сенсорам когда они доступны

**Что нужно изучить:** `super()` и наследование для кастомных сенсоров,
`yield` для генераторов (нужен для понимания deferrable operators).

---

### 13. Deferrable Operators — асинхронное ожидание

**Python, которого не хватает:** `asyncio`, `async`/`await`.

**Практика:** Обычный сенсор держит worker slot пока ждёт. Deferrable operator освобождает
slot и передаёт ожидание triggerer-процессу — это экономит ресурсы.

Для большинства операторов просто добавь `deferrable=True`:
```python
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor

wait_for_file = S3KeySensor(
    task_id="wait_for_habits_file",
    bucket_name="my-bucket",
    bucket_key="habits/today.csv",
    deferrable=True,   # освобождает worker slot пока ждёт
)
```

**Что нужно изучить:** базовый `async`/`await` и `asyncio` — это отдельная большая тема.
Для использования готовых deferrable operators знать async не обязательно.
Для написания своих — нужно.

---

### 14. Тестирование DAGов

**Python, которого не хватает:** `unittest` (у нас запланирован на день 7).

**Практика:** DAG-код — это обычный Python-код, его нужно тестировать.
Гайд называет тесты частью Software Development Lifecycle best practices.

```python
# tests/test_habit_dag.py
import pytest
from airflow.models import DagBag

def test_dag_loads_without_errors():
    dag_bag = DagBag(dag_folder="dags/", include_examples=False)
    assert "habit_analytics_dag" in dag_bag.dags
    assert len(dag_bag.import_errors) == 0

def test_dag_has_correct_tasks():
    dag_bag = DagBag(dag_folder="dags/", include_examples=False)
    dag = dag_bag.dags["habit_analytics_dag"]
    task_ids = [task.task_id for task in dag.tasks]
    assert "extract" in task_ids
    assert "load" in task_ids
```

**Что нужно изучить:** `unittest` / `pytest` — базовый синтаксис тестов.
`DagBag` — Airflow-специфичный класс для загрузки DAGов в тестах.

---

### 15. Connections — безопасное хранение credentials

**Python:** Только знание переменных окружения (`os.environ`).

**Практика:** Никогда не хардкоди пароли и токены в DAG-коде. Используй Airflow Connections —
они хранятся в метабазе или передаются через env-переменные.

```bash
# В .env файле (для локальной разработки)
AIRFLOW_CONN_MY_POSTGRES='postgresql://user:password@localhost:5432/habits'
```

```python
from airflow.hooks.base import BaseHook

@task
def load_to_postgres(data):
    conn = BaseHook.get_connection("my_postgres")   # по id из .env
    # используем conn.host, conn.login, conn.password
```

**Best practices:**
- В локальной разработке — `.env` файл
- В production — secrets backend (AWS Secrets Manager, HashiCorp Vault)
- Никогда не коммить `.env` в git

---

## Дорожная карта: Python → Airflow

| Python тема | Статус | Airflow практика, которую открывает |
|---|---|---|
| Классы, `__init__` | ✅ Пройдено | `PythonOperator`, понимание операторов |
| Декораторы | ✅ Пройдено | `@task`, `@dag`, `@task_group` |
| `*args`/`**kwargs` | ✅ Пройдено | Универсальные декораторы, `@task(**params)` |
| Исключения, `raise` | ✅ Пройдено | Валидация в задачах, понимание task failures |
| Ссылки и память | 📅 Следующее | Понимание XCom — почему объекты не копируются |
| `super()` | 📅 Следующее | Кастомные операторы, кастомные hooks |
| Приватность атрибутов | 📅 Следующее | Паттерны encapsulation в операторах |
| Итераторы, `yield` | 📅 Запланировано | Dynamic Task Mapping, сенсоры |
| `finally` | 📅 Запланировано | Teardown tasks, cleanup при ошибках |
| `unittest` | 📅 Запланировано | Тестирование DAGов |
| `with` statement | ⬜ Не начато | Традиционный синтаксис DAG |
| Type hints | ⬜ Не начато | Правильная работа XCom сериализации |
| `async`/`await` | ⬜ Не начато | Deferrable operators (своими руками) |
| Наследование | ⬜ Не начато | Кастомные операторы, hooks, task groups |

---

---

## Задание 1 — Первый DAG для habit_tracker

### Что будет участвовать

**Понятия Airflow:**
1. `@dag` — декоратор, который превращает функцию в DAG и регистрирует его в Airflow
2. `@task` — декоратор, который превращает Python-функцию в задачу (узел графа)
3. `dag_id` — уникальное имя DAG; TaskFlow берёт его из имени функции автоматически
4. TaskFlow API — стиль написания DAGов через декораторы (в отличие от традиционного `with DAG(...)`)
5. `start_date` — дата, с которой Airflow начинает считать расписание
6. `schedule` — как часто запускать DAG; `"@daily"` = раз в день в полночь
7. `catchup=False` — не перезапускать все интервалы с `start_date` до сегодня
8. XCom — механизм передачи данных между задачами; в TaskFlow работает через `return`
9. Автоматический граф зависимостей — TaskFlow сам выводит, какая задача от какой зависит, по аргументам
10. Регистрация DAG — вызов `habit_report_dag()` в конце файла обязателен; без него DAG не появится

**Пройденные темы Python:**
1. Декораторы — `@dag` и `@task` работают ровно как твой `@validate_date_args`: принимают функцию, возвращают wrapper
2. Вложенные функции — `@task`-задачи определены внутри `@dag`-функции, как `wrapper` внутри `decorator`
3. `return` из функции — возвращаемое значение задачи Airflow сохраняет и передаёт как аргумент в следующую
4. Функции как объекты — `@task` получает твою функцию как объект и оборачивает её, имя при этом сохраняется
5. Вызов функции — `habit_report_dag()` в конце файла — это вызов wrapper'а из `@dag`, который регистрирует DAG
6. `**kwargs` в декораторе — `@dag(start_date=..., schedule=...)` передаёт именованные аргументы в декоратор с параметрами; ты уже писал такие конструкции

---

### Задание

Создай файл `dags/habit_report_dag.py`.

Напиши DAG `habit_report_dag` из двух задач:

**Задача `get_habits`** — возвращает список из трёх строк:
```python
["Бег", "Чтение", "Медитация"]
```

**Задача `print_habits`** — принимает список, печатает каждую привычку:
```
1. Бег
2. Чтение
3. Медитация
```

**Обязательные требования:**
- `start_date=datetime(2024, 1, 1)`, `schedule="@daily"`, `catchup=False`
- Зависимости через аргументы: `print_habits(get_habits())`
- Вызов `habit_report_dag()` в конце файла
- Импорты: `dag`, `task` из `airflow.decorators`; `datetime` из `pendulum`
