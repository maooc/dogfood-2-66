"""
数据文件读写模块
"""

import json
import sqlite3
from io import StringIO
from pathlib import Path
from typing import Any, Dict, List, Optional, Union

import pandas as pd


class DataIOError(Exception):
    """数据 IO 错误"""
    pass


class DataFrameIO:
    """DataFrame 文件读写类"""

    SUPPORTED_FORMATS = {'csv', 'json', 'parquet', 'xlsx', 'sqlite'}

    @classmethod
    def read(cls, file_path: Union[str, Path], format_type: Optional[str] = None, **kwargs) -> pd.DataFrame:
        """
        读取数据文件

        Args:
            file_path: 文件路径
            format_type: 文件格式，自动检测
            **kwargs: 额外的读取参数

        Returns:
            DataFrame
        """
        file_path = Path(file_path)

        if not file_path.exists():
            raise DataIOError(f"文件不存在: {file_path}")

        if format_type is None:
            format_type = cls._detect_format(file_path)

        format_type = format_type.lower()

        try:
            if format_type == 'csv':
                return cls._read_csv(file_path, **kwargs)
            elif format_type == 'json':
                return cls._read_json(file_path, **kwargs)
            elif format_type == 'parquet':
                return cls._read_parquet(file_path, **kwargs)
            elif format_type == 'xlsx':
                return cls._read_excel(file_path, **kwargs)
            elif format_type == 'sqlite':
                table_name = kwargs.get('table', 'data')
                return cls._read_sqlite(file_path, table_name)
            else:
                raise DataIOError(f"不支持的文件格式: {format_type}")
        except Exception as e:
            raise DataIOError(f"读取文件失败 {file_path}: {e}")

    @classmethod
    def write(cls, df: pd.DataFrame, file_path: Union[str, Path], format_type: Optional[str] = None, **kwargs) -> None:
        """
        写入数据文件

        Args:
            df: DataFrame
            file_path: 文件路径
            format_type: 文件格式，自动检测
            **kwargs: 额外的写入参数
        """
        file_path = Path(file_path)
        file_path.parent.mkdir(parents=True, exist_ok=True)

        if format_type is None:
            format_type = cls._detect_format(file_path)

        format_type = format_type.lower()

        try:
            if format_type == 'csv':
                cls._write_csv(df, file_path, **kwargs)
            elif format_type == 'json':
                cls._write_json(df, file_path, **kwargs)
            elif format_type == 'parquet':
                cls._write_parquet(df, file_path, **kwargs)
            elif format_type == 'xlsx':
                cls._write_excel(df, file_path, **kwargs)
            elif format_type == 'sqlite':
                table_name = kwargs.get('table', 'data')
                cls._write_sqlite(df, file_path, table_name)
            else:
                raise DataIOError(f"不支持的文件格式: {format_type}")
        except Exception as e:
            raise DataIOError(f"写入文件失败 {file_path}: {e}")

    @classmethod
    def _detect_format(cls, file_path: Path) -> str:
        """检测文件格式"""
        suffix = file_path.suffix.lower()
        format_map = {
            '.csv': 'csv',
            '.json': 'json',
            '.parquet': 'parquet',
            '.pq': 'parquet',
            '.xlsx': 'xlsx',
            '.xls': 'xlsx',
            '.db': 'sqlite',
            '.sqlite': 'sqlite',
            '.sqlite3': 'sqlite',
        }
        format_type = format_map.get(suffix)
        if not format_type:
            raise DataIOError(f"无法检测文件格式: {suffix}")
        return format_type

    @classmethod
    def _read_csv(cls, file_path: Path, **kwargs) -> pd.DataFrame:
        """读取 CSV"""
        default_kwargs = {'encoding': 'utf-8'}
        default_kwargs.update(kwargs)
        return pd.read_csv(file_path, **default_kwargs)

    @classmethod
    def _read_json(cls, file_path: Path, **kwargs) -> pd.DataFrame:
        """读取 JSON"""
        default_kwargs = {'orient': 'records'}
        default_kwargs.update(kwargs)
        return pd.read_json(file_path, **default_kwargs)

    @classmethod
    def _read_parquet(cls, file_path: Path, **kwargs) -> pd.DataFrame:
        """读取 Parquet"""
        return pd.read_parquet(file_path, **kwargs)

    @classmethod
    def _read_excel(cls, file_path: Path, **kwargs) -> pd.DataFrame:
        """读取 Excel"""
        default_kwargs = {'engine': 'openpyxl'}
        default_kwargs.update(kwargs)
        return pd.read_excel(file_path, **default_kwargs)

    @classmethod
    def _read_sqlite(cls, file_path: Path, table_name: str) -> pd.DataFrame:
        """读取 SQLite"""
        conn = sqlite3.connect(file_path)
        try:
            df = pd.read_sql_query(f"SELECT * FROM {table_name}", conn)
            return df
        finally:
            conn.close()

    @classmethod
    def _write_csv(cls, df: pd.DataFrame, file_path: Path, **kwargs) -> None:
        """写入 CSV"""
        default_kwargs = {'index': False, 'encoding': 'utf-8'}
        default_kwargs.update(kwargs)
        df.to_csv(file_path, **default_kwargs)

    @classmethod
    def _write_json(cls, df: pd.DataFrame, file_path: Path, **kwargs) -> None:
        """写入 JSON"""
        default_kwargs = {'orient': 'records', 'force_ascii': False, 'indent': 2}
        default_kwargs.update(kwargs)
        df.to_json(file_path, **default_kwargs)

    @classmethod
    def _write_parquet(cls, df: pd.DataFrame, file_path: Path, **kwargs) -> None:
        """写入 Parquet"""
        df.to_parquet(file_path, **kwargs)

    @classmethod
    def _write_excel(cls, df: pd.DataFrame, file_path: Path, **kwargs) -> None:
        """写入 Excel"""
        default_kwargs = {'index': False, 'engine': 'openpyxl'}
        default_kwargs.update(kwargs)
        df.to_excel(file_path, **default_kwargs)

    @classmethod
    def _write_sqlite(cls, df: pd.DataFrame, file_path: Path, table_name: str) -> None:
        """写入 SQLite"""
        conn = sqlite3.connect(file_path)
        try:
            df.to_sql(table_name, conn, if_exists='replace', index=False)
        finally:
            conn.close()

    @classmethod
    def get_info(cls, file_path: Union[str, Path]) -> Dict[str, Any]:
        """获取数据文件信息"""
        file_path = Path(file_path)

        if not file_path.exists():
            return {"exists": False}

        try:
            df = cls.read(file_path)
            return {
                "exists": True,
                "format": cls._detect_format(file_path),
                "rows": len(df),
                "columns": len(df.columns),
                "column_names": list(df.columns),
                "dtypes": {col: str(dtype) for col, dtype in df.dtypes.items()},
                "memory_usage": df.memory_usage(deep=True).sum()
            }
        except Exception as e:
            return {"exists": True, "error": str(e)}
