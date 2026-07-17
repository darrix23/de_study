import pyspark.sql.functions as F
from pyspark.sql import SparkSession
import os

os.environ['PYSPARK_PYTHON'] = r'C:\Users\1\.conda\envs\untitled\python.exe'

spark = (SparkSession.builder
    .appName('HabitStats')
    .master('local[1]')
    .config('spark.pyspark.python', r'C:\Users\1\.conda\envs\untitled\python.exe')
    .getOrCreate()
)

data = [('Зарядка', '2026-06-10')]
df = spark.createDataFrame(data, ['habit_name', 'date'])

df_grouped = df.groupBy('habit_name').count()

df_grouped.show()

df_grouped.explain()








