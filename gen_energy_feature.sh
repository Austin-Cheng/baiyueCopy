#!/bin/bash

# 将第一个参数赋值给变量
if [ "$#" -eq 4 ]; then
# 执行Python脚本并传递日期参数
  python3 gen_energy_feature.py --node_id "$1" --node_name "$2" --st "$3" --et "$4"
else
  python3 gen_energy_feature.py
fi

if [ $? -ne 0 ]; then
    exit 1
fi

exit 0
