#!/bin/bash

start_time="$1"
end_time="$2"

start_timestamp=$(date -d "$start_time" +%s)
end_timestamp=$(date -d "$end_time" +%s)
current_timestamp=$start_timestamp
while [ $current_timestamp -le $end_timestamp ]; do
  human_readable_time=$(date -d @$current_timestamp "+%Y-%m-%d %H:%M:%S")
  echo "Current time: $human_readable_time"
  python3 predict.py --st "$human_readable_time"
  let current_timestamp+=3600
done

if [ $? -ne 0 ]; then
    exit 1
fi

exit 0
