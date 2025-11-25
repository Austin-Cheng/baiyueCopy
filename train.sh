#!/bin/bash

python3 gen_energy_feature.py

if [ $? -ne 0 ]; then
    exit 1
fi

python3 first_train.py

if [ $? -ne 0 ]; then
    exit 1
fi

day_of_week=$(date +%u)
if [ "$day_of_week" -eq 7 ]; then
    python3 scheduled_train.py
fi

if [ $? -ne 0 ]; then
    exit 1
fi

exit 0
