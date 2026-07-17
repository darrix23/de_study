# analytics_engine.py — пишем с нуля
import datetime

def validate_completion_date(date_str):
    if not isinstance(date_str, str) or len(date_str) == 0:
        raise ValueError('Нужна строка, алло')
    return date_str

def validate_date_args(func):
    def wrapper(*args, **kwargs):
        try:
            datetime.datetime.strptime(args[1], '%Y-%m-%d')            
            return func(*args, **kwargs)
        except ValueError:
            raise ValueError(f'Беда, брат, строка-дата не валидная. {args[1]}')
    return wrapper

def logg_call(func):
    def wrapper(*args, **kwargs):
        print(f'Вызов: {__name__} | args: {args} | kwargs: | {kwargs}')
        return func(*args, **kwargs)
    return wrapper

class HabitRecord ():

    def __init__(self, habit_id: int, name: str, completions=None) -> None:
        self.habit_id = habit_id 
        self.name = name
        self.completions = completions if completions is not None else []

    @property
    def name(self) -> str:
        return self._name

    @name.setter
    def name(self, value: str) -> None:
        if not isinstance(value, str) or len(value) == 0:
            raise ValueError('Имя должно быть не пустой строкой')
        else:
            self._name = value

    @validate_date_args
    def add_completion(self, date_str: str) -> None:
        if date_str not in self.completions:
            self.completions.append(date_str)
    
    @logg_call
    def bulk_add_completions(self, *dates):
        for date in dates: 
            self.add_completion(date)


if __name__ == '__main__':
    record = HabitRecord(1, 'Бег')
    record.add_completion('2026-06-04')
    record.bulk_add_completions('2026-06-03', '2026-06-04', '2026-06-05')
    print(record.name, record.completions)
    