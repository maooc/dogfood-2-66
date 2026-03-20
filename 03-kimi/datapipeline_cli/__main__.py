#!/usr/bin/env python
"""
入口点包装器 - 完全抑制 NumPy/Pandas 警告
"""
import os
import sys
import warnings
import io
import contextlib

# 在导入任何其他模块之前设置环境变量
os.environ['NUMEXPR_NUM_THREADS'] = '1'
os.environ['NUMEXPR_MAX_THREADS'] = '1'
os.environ['PANDAS_SILENCE_NO_NUMEXPR'] = '1'
os.environ['PYTHONWARNINGS'] = 'ignore'

# 抑制所有警告
warnings.filterwarnings('ignore', category=DeprecationWarning)
warnings.filterwarnings('ignore', category=UserWarning)
warnings.filterwarnings('ignore', category=FutureWarning)
warnings.filterwarnings('ignore', message='.*')

# 将 stderr 重定向到 null 来完全抑制导入期间的错误输出
class DevNull:
    def write(self, msg):
        pass
    def flush(self):
        pass

# 保存原始 stderr
original_stderr = sys.stderr

# 在导入期间使用 DevNull
sys.stderr = DevNull()

try:
    from datapipeline_cli.cli import main
finally:
    # 恢复原始 stderr
    sys.stderr = original_stderr

if __name__ == '__main__':
    main()
