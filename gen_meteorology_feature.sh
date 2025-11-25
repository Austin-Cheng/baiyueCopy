#!/bin/bash

# 将第一个参数赋值给变量
if [ "$#" -eq 2 ]; then
# 执行Python脚本并传递日期参数
  python3 gen_meteorology_feature.py --st "$1" --et "$2"
else
  python3 gen_meteorology_feature.py
fi