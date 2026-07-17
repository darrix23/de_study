# =============================================================================
# ТЕМА: super() — зачем нужен и как работает
# =============================================================================
#
# Ты уже знаешь классы и __init__. Теперь добавим наследование.
#
# Когда класс B наследует класс A и определяет свой __init__,
# Python НЕ вызывает __init__ родителя автоматически.
# Ты должен сделать это сам — через super().
#
# Без super():
#
#   class Animal:
#       def __init__(self, name):
#           self.name = name
#           self.alive = True        # ← никогда не выполнится в Dog
#
#   class Dog(Animal):
#       def __init__(self, name, breed):
#           self.breed = breed       # Animal.__init__ не вызван
#
#   d = Dog("Rex", "Husky")
#   print(d.alive)  # AttributeError — атрибут не создан
#
# С super():
#
#   class Dog(Animal):
#       def __init__(self, name, breed):
#           super().__init__(name)   # ← вызываем Animal.__init__ вручную
#           self.breed = breed
#
#   d = Dog("Rex", "Husky")
#   print(d.alive)  # True — Animal.__init__ отработал
#
# super() — это ссылка на родительский класс.
# super().__init__(...) — вызов __init__ родителя с нужными аргументами.
#
# =============================================================================
# КАК ЭТО ВЫГЛЯДИТ В AIRFLOW
# =============================================================================
#
# В Airflow есть базовый класс BaseOperator. Он отвечает за всё, что нужно
# Airflow: task_id, retries, зависимости, связь со scheduler и т.д.
#
# Когда ты создаёшь свой оператор — ты наследуешь BaseOperator.
# Если не вызвать super().__init__(**kwargs), BaseOperator не настроится
# и Airflow не сможет зарегистрировать задачу.
#
#   class PrintHabitOperator(BaseOperator):
#
#       def __init__(self, habit_name: str, **kwargs):
#           super().__init__(**kwargs)   # ← BaseOperator получает task_id, retries и т.д.
#           self.habit_name = habit_name
#
#       def execute(self, context):
#           print(f"Привычка: {self.habit_name}")
#
# **kwargs здесь — это всё, что передаёт Airflow: task_id="...", retries=1 и т.д.
# Мы их не трогаем — просто прокидываем в родителя через **kwargs.
# Ты уже писал такой приём в декораторе: func(*args, **kwargs).
#
# =============================================================================
# ЗАДАНИЕ
# =============================================================================
#
# Напиши DAG habit_operator_dag, который использует кастомный оператор.
#
# 1. Создай класс PrintHabitOperator(BaseOperator):
#    - __init__ принимает habit_name: str и **kwargs
#    - вызывает super().__init__(**kwargs)
#    - сохраняет self.habit_name = habit_name
#    - метод execute(self, context) печатает: "Привычка: {habit_name}"
#
# 2. Создай DAG habit_operator_dag:
#    - start_date=datetime(2024, 1, 1), schedule="@daily", catchup=False
#    - одна задача: PrintHabitOperator с habit_name="Бег" и task_id="print_habit"
#    - вызов habit_operator_dag() в конце файла
#
# Пиши код ниже этой строки.
# =============================================================================

from airflow.models import BaseOperator
from airflow.decorators import dag
from pendulum import datetime

class PrintHabitOperator(BaseOperator):

    def __init__(self, habit_name:str, **kwargs):
        super().__init__(**kwargs)
        self.habit_name = habit_name 

    def execute(self, context):
        print(f'Привычка: {self.habit_name}')

@dag(start_date=datetime(2024, 1, 1), schedule='@daily', catchup=False)
def habit_operator_dag():
    print_habit = PrintHabitOperator(task_id='get_habit', habit_name='Бег')

habit_operator_dag()

