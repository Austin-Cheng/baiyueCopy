import pandas as pd
import numpy as np


def gen_datetime_features(start_time, end_time, freq='h'):
    dt = pd.date_range(start=start_time, end=end_time, freq=freq, inclusive='both')

    df = pd.DataFrame(
        {
            'year': dt.year,
            'quarter': dt.quarter,
            'month': dt.month,
            'day': dt.day,
            'hour': dt.hour,
            # 'week_of_year': dt.weekofyear,
            'day_of_week': dt.dayofweek + 1,
            'is_workday': dt.dayofweek < 5,
            'weekday': dt.weekday,
            'day_of_year': dt.dayofyear,
            # 'is_holiday': [d.strftime('%Y-%m-%d') in cn_holidays for d in dt],
            'sin_dayofyear': np.sin(np.pi * dt.dayofyear / 183),
            'cos_dayofyear': np.cos(np.pi * dt.dayofyear / 183),
            'sin_hour': np.sin(np.pi * dt.hour / 12),
            'cos_hour': np.cos(np.pi * dt.hour / 12),
            'sin_month': np.sin(np.pi * dt.month / 6),
            'cos_month': np.cos(np.pi * dt.month / 6),
        },
        index=dt
    )

    df['time_of_day'] = pd.cut(
        df['hour'],
        bins=[0, 6, 12, 18, 24],
        labels=[1, 2, 3, 4],
        include_lowest=True
    )

    df['is_workday'] = df['is_workday'].apply(lambda x: 1 if x else 0)

    return df


if __name__ == '__main__':
    df = gen_datetime_features('20240411', '20240702')
