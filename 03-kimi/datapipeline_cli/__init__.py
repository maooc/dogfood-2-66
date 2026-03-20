"""
DataPipeline CLI - 本地数据处理流水线工具
"""

# 抑制 NumPy/Pandas 兼容性警告
import warnings
import os

# 设置环境变量抑制 numexpr/bottleneck 警告
os.environ['NUMEXPR_NUM_THREADS'] = '1'
os.environ['NUMEXPR_MAX_THREADS'] = '1'

# 抑制导入警告
warnings.filterwarnings('ignore', category=DeprecationWarning)
warnings.filterwarnings('ignore', category=UserWarning)
warnings.filterwarnings('ignore', message='.*_ARRAY_API.*')
warnings.filterwarnings('ignore', message='.*NumPy 1.x.*')
warnings.filterwarnings('ignore', message='.*numexpr.*')
warnings.filterwarnings('ignore', message='.*bottleneck.*')

__version__ = "1.0.0"
__author__ = "DataPipeline Team"
