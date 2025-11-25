import os
from datetime import datetime


cur_dir = os.path.dirname(os.path.abspath(__file__))
print('current directory path:', cur_dir)


model_path = os.path.join(cur_dir, 'model')
config_path = os.path.join(cur_dir, 'config')
data_path = os.path.join(cur_dir, 'data')
jar_path = os.path.join(cur_dir, 'jars')

jar_files = [os.path.join(jar_path, file) for file in os.listdir(jar_path)]
print(jar_files)

current_date = datetime.strftime(datetime.now(), '%Y-%m-%d')
current_time = datetime.strftime(datetime.now(), '%Y-%m-%d %H:%M:%S')
