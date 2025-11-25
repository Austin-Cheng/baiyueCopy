#!/bin/bash

# 将第一个参数赋值给变量
if [ "$#" -eq 1 ]; then
# 执行Python脚本并传递日期参数
  python3 predict.py --st "$1"
else
  python3 predict.py
fi

if [ $? -ne 0 ]; then
    exit 1
fi

exit 0

