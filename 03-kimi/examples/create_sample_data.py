"""
生成示例数据文件
"""

import pandas as pd
import numpy as np
from pathlib import Path


def create_sample_data():
    """创建基础示例数据"""
    np.random.seed(42)

    data = {
        'user_name': [' 张三  ', '李四', '王五', '赵六', '  钱七  ', '张三', None, '孙八'],
        'email': ['zhangsan@example.com', 'lisi@test.com', 'wangwu@demo.com',
                  'zhaoliu@example.com', 'qianqi@test.com', 'zhangsan@example.com',
                  'wuba@demo.com', None],
        'age': ['25', '30', '35', 'abc', '28', '25', '32', '29'],
        'salary': ['5000.50', '6000', '7500.75', '8000', 'invalid', '5000.50', '6500', '7200'],
        'city': ['  北京  ', '上海', '广州', None, '深圳', '北京', '杭州', '成都'],
        'is_active': ['true', 'false', 'true', 'true', 'false', 'true', 'true', 'false']
    }

    df = pd.DataFrame(data)

    # 保存到 data 目录
    Path('./data').mkdir(exist_ok=True)
    df.to_csv('./data/sample_data.csv', index=False, encoding='utf-8')
    print("✓ 已创建 sample_data.csv")
    return df


def create_sales_data():
    """创建销售示例数据"""
    np.random.seed(123)

    n_records = 100

    data = {
        'order_id': [f'ORD{str(i).zfill(5)}' for i in range(1, n_records + 1)],
        'customer_name': np.random.choice(['  客户A  ', '客户B', '客户C', '客户D', '客户E', None], n_records),
        'product_name': np.random.choice(['产品X', '  产品Y  ', '产品Z', '产品W', '产品V'], n_records),
        'category': np.random.choice(['电子产品', '服装', '食品', None, '家居'], n_records),
        'region': np.random.choice(['华北', '华东', '华南', '华西'], n_records),
        'order_date': pd.date_range(start='2024-01-01', periods=n_records, freq='D').tolist(),
        'amount': np.random.choice([100.50, 200.75, 150.00, None, 300.25, 50.00, 500.00], n_records),
        'quantity': np.random.choice([1, 2, 3, 4, 5, None], n_records),
    }

    # 添加一些重复订单
    data['order_id'][-5:] = data['order_id'][:5]

    df = pd.DataFrame(data)

    # 添加月份列用于聚合
    df['order_month'] = pd.to_datetime(df['order_date']).dt.to_period('M').astype(str)

    # 保存到 data 目录
    Path('./data').mkdir(exist_ok=True)
    df.to_csv('./data/sales_data.csv', index=False, encoding='utf-8')
    print("✓ 已创建 sales_data.csv")
    return df


if __name__ == '__main__':
    print("生成示例数据...")
    create_sample_data()
    create_sales_data()
    print("\n示例数据生成完成！")
    print("文件位置: ./data/sample_data.csv, ./data/sales_data.csv")
