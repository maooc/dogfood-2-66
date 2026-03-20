"""
真实任务处理器实现
"""

import re
import time
from abc import ABC, abstractmethod
from typing import Any, Callable, Dict, List, Optional, Union

import pandas as pd
import numpy as np

from .data_io import DataFrameIO, DataIOError
from .models import TaskConfig, TaskResult, TaskStatus


class TaskHandler(ABC):
    """任务处理器基类"""

    def __init__(self, config: TaskConfig):
        self.config = config
        self._df: Optional[pd.DataFrame] = None  # 保存处理后的数据

    @abstractmethod
    def execute(self, df: pd.DataFrame, context: Dict[str, Any]) -> TaskResult:
        """
        执行任务

        Args:
            df: 输入数据
            context: 上下文信息

        Returns:
            TaskResult
        """
        pass

    def validate_params(self, required_params: List[str]) -> None:
        """验证必需参数"""
        missing = [p for p in required_params if p not in self.config.params]
        if missing:
            raise ValueError(f"缺少必需参数: {', '.join(missing)}")

    def _create_result(self, df: pd.DataFrame, message: str, output: Optional[Dict] = None) -> TaskResult:
        """创建任务结果"""
        self._df = df  # 保存 DataFrame 供引擎使用
        result_output = output or {}
        result_output.update({
            "rows": len(df),
            "columns": len(df.columns),
            "column_names": list(df.columns)
        })
        return TaskResult(
            task_name=self.config.name,
            status=TaskStatus.SUCCESS,
            message=message,
            output=result_output
        )

    def _create_error_result(self, error: str) -> TaskResult:
        """创建错误结果"""
        return TaskResult(
            task_name=self.config.name,
            status=TaskStatus.FAILED,
            message=f"任务执行失败: {error}",
            error=error
        )


class CleanTaskHandler(TaskHandler):
    """真实数据清洗任务处理器"""

    def execute(self, df: pd.DataFrame, context: Dict[str, Any]) -> TaskResult:
        try:
            params = self.config.params
            operations = params.get('operations', [])

            if not operations:
                return self._create_result(df, "无清洗操作")

            initial_rows = len(df)
            operations_performed = []

            for op in operations:
                op_type = op.get('type')

                if op_type == 'remove_nulls':
                    subset = op.get('subset')
                    how = op.get('how', 'any')
                    df = df.dropna(subset=subset, how=how)
                    operations_performed.append(f"remove_nulls(how={how})")

                elif op_type == 'remove_duplicates':
                    subset = op.get('subset')
                    keep = op.get('keep', 'first')
                    df = df.drop_duplicates(subset=subset, keep=keep)
                    operations_performed.append(f"remove_duplicates(keep={keep})")

                elif op_type == 'trim_whitespace':
                    columns = op.get('columns', df.select_dtypes(include=['object']).columns)
                    for col in columns:
                        if col in df.columns:
                            df[col] = df[col].astype(str).str.strip()
                    operations_performed.append(f"trim_whitespace(cols={len(columns)})")

                elif op_type == 'replace_values':
                    column = op.get('column')
                    old_value = op.get('old_value')
                    new_value = op.get('new_value')
                    if column and column in df.columns:
                        df[column] = df[column].replace(old_value, new_value)
                        operations_performed.append(f"replace_values({column})")

                elif op_type == 'fill_nulls':
                    column = op.get('column')
                    value = op.get('value')
                    method = op.get('method')  # 'ffill', 'bfill'
                    if column and column in df.columns:
                        if method:
                            df[column] = df[column].fillna(method=method)
                        else:
                            df[column] = df[column].fillna(value)
                        operations_performed.append(f"fill_nulls({column})")

                elif op_type == 'remove_outliers':
                    column = op.get('column')
                    method = op.get('method', 'iqr')  # 'iqr', 'zscore'
                    if column and column in df.columns:
                        if method == 'iqr':
                            Q1 = df[column].quantile(0.25)
                            Q3 = df[column].quantile(0.75)
                            IQR = Q3 - Q1
                            lower = Q1 - 1.5 * IQR
                            upper = Q3 + 1.5 * IQR
                            df = df[(df[column] >= lower) & (df[column] <= upper)]
                        elif method == 'zscore':
                            threshold = op.get('threshold', 3)
                            z_scores = np.abs((df[column] - df[column].mean()) / df[column].std())
                            df = df[z_scores < threshold]
                        operations_performed.append(f"remove_outliers({column}, {method})")

            final_rows = len(df)
            removed_rows = initial_rows - final_rows

            return self._create_result(
                df,
                f"清洗完成: {len(operations_performed)} 个操作, 移除 {removed_rows} 行",
                {
                    "operations_performed": operations_performed,
                    "initial_rows": initial_rows,
                    "final_rows": final_rows,
                    "removed_rows": removed_rows
                }
            )

        except Exception as e:
            return self._create_error_result(str(e))


class TransformTaskHandler(TaskHandler):
    """真实数据转换任务处理器"""

    def execute(self, df: pd.DataFrame, context: Dict[str, Any]) -> TaskResult:
        try:
            params = self.config.params
            transformations = params.get('transformations', [])

            if not transformations:
                return self._create_result(df, "无转换操作")

            transformations_applied = []

            for trans in transformations:
                trans_type = trans.get('type')

                if trans_type == 'rename_column':
                    old_name = trans.get('old_name')
                    new_name = trans.get('new_name')
                    if old_name and new_name and old_name in df.columns:
                        df = df.rename(columns={old_name: new_name})
                        transformations_applied.append(f"rename:{old_name}->{new_name}")

                elif trans_type == 'cast_type':
                    column = trans.get('column')
                    dtype = trans.get('dtype')
                    if column and dtype and column in df.columns:
                        try:
                            if dtype == 'int':
                                df[column] = pd.to_numeric(df[column], errors='coerce').astype('Int64')
                            elif dtype == 'float':
                                df[column] = pd.to_numeric(df[column], errors='coerce')
                            elif dtype == 'str':
                                df[column] = df[column].astype(str)
                            elif dtype == 'datetime':
                                df[column] = pd.to_datetime(df[column], errors='coerce')
                            elif dtype == 'bool':
                                df[column] = df[column].astype(bool)
                            else:
                                df[column] = df[column].astype(dtype)
                            transformations_applied.append(f"cast:{column}->{dtype}")
                        except Exception as e:
                            transformations_applied.append(f"cast:{column}->{dtype}(failed: {e})")

                elif trans_type == 'add_column':
                    column = trans.get('column')
                    value = trans.get('value')
                    expression = trans.get('expression')  # 支持简单表达式
                    if column:
                        if expression:
                            # 使用 eval 计算表达式（注意：生产环境应使用更安全的方式）
                            try:
                                df[column] = df.eval(expression)
                            except:
                                df[column] = eval(expression, {"df": df, "np": np, "pd": pd})
                        else:
                            df[column] = value
                        transformations_applied.append(f"add:{column}")

                elif trans_type == 'drop_column':
                    columns = trans.get('columns', [])
                    if isinstance(columns, str):
                        columns = [columns]
                    existing_cols = [c for c in columns if c in df.columns]
                    if existing_cols:
                        df = df.drop(columns=existing_cols)
                        transformations_applied.append(f"drop:{','.join(existing_cols)}")

                elif trans_type == 'filter_rows':
                    condition = trans.get('condition')
                    if condition:
                        try:
                            df = df.query(condition)
                            transformations_applied.append(f"filter:{condition}")
                        except Exception as e:
                            transformations_applied.append(f"filter:{condition}(failed: {e})")

                elif trans_type == 'sort':
                    columns = trans.get('columns', [])
                    ascending = trans.get('ascending', True)
                    if columns:
                        if isinstance(columns, str):
                            columns = [columns]
                        existing_cols = [c for c in columns if c in df.columns]
                        if existing_cols:
                            df = df.sort_values(by=existing_cols, ascending=ascending)
                            transformations_applied.append(f"sort:{','.join(existing_cols)}")

            return self._create_result(
                df,
                f"转换完成: {len(transformations_applied)} 个转换",
                {"transformations_applied": transformations_applied}
            )

        except Exception as e:
            return self._create_error_result(str(e))


class AggregateTaskHandler(TaskHandler):
    """真实数据聚合任务处理器"""

    def execute(self, df: pd.DataFrame, context: Dict[str, Any]) -> TaskResult:
        try:
            params = self.config.params
            group_by = params.get('group_by', [])
            aggregations = params.get('aggregations', [])

            if not group_by or not aggregations:
                return self._create_error_result("缺少 group_by 或 aggregations 参数")

            # 验证分组列存在
            missing_cols = [c for c in group_by if c not in df.columns]
            if missing_cols:
                return self._create_error_result(f"分组列不存在: {missing_cols}")

            agg_dict = {}
            agg_info = []

            for agg in aggregations:
                column = agg.get('column')
                func = agg.get('function')
                alias = agg.get('alias')

                if not column or not func:
                    continue

                if column not in df.columns:
                    agg_info.append(f"{column}(column not found)")
                    continue

                # 使用 pandas 支持的聚合方式
                if column not in agg_dict:
                    agg_dict[column] = []
                agg_dict[column].append((func, alias or func))

                agg_info.append(f"{column}:{func}->{alias or func}")

            if not agg_dict:
                return self._create_error_result("没有有效的聚合操作")

            # 构建 pandas agg 参数
            pd_agg = {}
            rename_map = {}
            for col, funcs in agg_dict.items():
                if len(funcs) == 1:
                    func, alias = funcs[0]
                    pd_agg[col] = func
                    if alias != func:
                        rename_map[col] = f"{col}_{alias}"
                else:
                    pd_agg[col] = [f for f, _ in funcs]

            # 执行聚合
            result_df = df.groupby(group_by, as_index=False).agg(pd_agg)

            # 展平多级列名并应用别名
            if isinstance(result_df.columns, pd.MultiIndex):
                new_columns = []
                for col in result_df.columns.values:
                    if col[1] not in ['nan', 'NaN']:
                        new_columns.append(f"{col[0]}_{col[1]}")
                    else:
                        new_columns.append(col[0])
                result_df.columns = new_columns
            elif rename_map:
                result_df = result_df.rename(columns=rename_map)

            return self._create_result(
                result_df,
                f"聚合完成: {len(result_df)} 个分组",
                {
                    "group_by": group_by,
                    "aggregations": agg_info,
                    "original_rows": len(df),
                    "result_rows": len(result_df)
                }
            )

        except Exception as e:
            return self._create_error_result(str(e))


class ExportTaskHandler(TaskHandler):
    """真实数据导出任务处理器"""

    def execute(self, df: pd.DataFrame, context: Dict[str, Any]) -> TaskResult:
        try:
            params = self.config.params
            destination = params.get('destination', 'local')
            format_type = params.get('format', 'csv')
            path = params.get('path')

            if not path:
                return self._create_error_result("缺少必需的 path 参数")

            # 写入文件
            write_kwargs = {}
            if format_type == 'csv':
                write_kwargs['index'] = params.get('index', False)
            elif format_type == 'json':
                write_kwargs['orient'] = params.get('orient', 'records')
            elif format_type == 'sqlite':
                write_kwargs['table'] = params.get('table', 'data')

            DataFrameIO.write(df, path, format_type, **write_kwargs)

            # 获取文件信息
            file_info = DataFrameIO.get_info(path)

            return TaskResult(
                task_name=self.config.name,
                status=TaskStatus.SUCCESS,
                message=f"导出完成: {len(df)} 条记录到 {path}",
                output={
                    "destination": destination,
                    "format": format_type,
                    "path": path,
                    "records_exported": len(df),
                    "file_info": file_info
                }
            )

        except Exception as e:
            return self._create_error_result(str(e))


class LoadTaskHandler(TaskHandler):
    """数据加载任务处理器"""

    def execute(self, df: pd.DataFrame, context: Dict[str, Any]) -> TaskResult:
        """
        加载数据文件
        注意：这是特殊的起始任务，输入 df 通常为 None
        """
        try:
            params = self.config.params
            source = params.get('source')
            format_type = params.get('format')

            if not source:
                return self._create_error_result("缺少必需的 source 参数")

            read_kwargs = {}
            if format_type == 'csv':
                read_kwargs['encoding'] = params.get('encoding', 'utf-8')
                read_kwargs['sep'] = params.get('sep', ',')

            loaded_df = DataFrameIO.read(source, format_type, **read_kwargs)

            file_info = DataFrameIO.get_info(source)

            return self._create_result(
                loaded_df,
                f"加载完成: {len(loaded_df)} 条记录从 {source}",
                {
                    "source": source,
                    "format": file_info.get('format', 'unknown'),
                    "file_info": file_info
                }
            )

        except Exception as e:
            return self._create_error_result(str(e))


class CustomTaskHandler(TaskHandler):
    """自定义任务处理器"""

    def execute(self, df: pd.DataFrame, context: Dict[str, Any]) -> TaskResult:
        try:
            params = self.config.params
            script = params.get('script')
            function = params.get('function')

            if script:
                # 执行 Python 脚本
                local_vars = {"df": df, "pd": pd, "np": np, "context": context}
                exec(script, local_vars)
                if "df" in local_vars:
                    df = local_vars["df"]
                return self._create_result(df, "自定义脚本执行完成")

            elif function:
                # 调用指定函数
                return self._create_error_result("函数调用尚未实现")

            else:
                return self._create_error_result("缺少 script 或 function 参数")

        except Exception as e:
            return self._create_error_result(str(e))


class TaskHandlerFactory:
    """任务处理器工厂"""

    _handlers = {
        'load': LoadTaskHandler,
        'clean': CleanTaskHandler,
        'transform': TransformTaskHandler,
        'aggregate': AggregateTaskHandler,
        'export': ExportTaskHandler,
        'custom': CustomTaskHandler,
    }

    @classmethod
    def get_handler(cls, config: TaskConfig) -> TaskHandler:
        """获取任务处理器"""
        handler_class = cls._handlers.get(config.type.value)
        if not handler_class:
            raise ValueError(f"未知的任务类型: {config.type.value}")
        return handler_class(config)

    @classmethod
    def register_handler(cls, task_type: str, handler_class: type) -> None:
        """注册新的任务处理器"""
        cls._handlers[task_type] = handler_class
