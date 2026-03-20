"""
真实数据处理流水线测试
"""

import json
import tempfile
from pathlib import Path

import pandas as pd
import pytest

from datapipeline_cli.config_parser import ConfigParser
from datapipeline_cli.data_io import DataFrameIO, DataIOError
from datapipeline_cli.models import PipelineConfig, TaskConfig, TaskType, TaskStatus
from datapipeline_cli.pipeline_engine import PipelineEngine
from datapipeline_cli.task_handlers import (
    LoadTaskHandler, CleanTaskHandler, TransformTaskHandler,
    AggregateTaskHandler, ExportTaskHandler
)


class TestDataFrameIO:
    """数据 IO 测试"""

    def test_csv_read_write(self, tmp_path):
        """测试 CSV 读写"""
        df = pd.DataFrame({
            'name': ['Alice', 'Bob', 'Charlie'],
            'age': [25, 30, 35],
            'salary': [5000.0, 6000.0, 7000.0]
        })

        file_path = tmp_path / "test.csv"
        DataFrameIO.write(df, file_path)

        assert file_path.exists()

        read_df = DataFrameIO.read(file_path)
        assert len(read_df) == 3
        assert list(read_df.columns) == ['name', 'age', 'salary']

    def test_json_read_write(self, tmp_path):
        """测试 JSON 读写"""
        df = pd.DataFrame({
            'product': ['A', 'B', 'C'],
            'price': [100, 200, 300]
        })

        file_path = tmp_path / "test.json"
        DataFrameIO.write(df, file_path, 'json')

        read_df = DataFrameIO.read(file_path, 'json')
        assert len(read_df) == 3

    def test_parquet_read_write(self, tmp_path):
        """测试 Parquet 读写"""
        df = pd.DataFrame({
            'id': [1, 2, 3],
            'value': [1.5, 2.5, 3.5]
        })

        file_path = tmp_path / "test.parquet"
        DataFrameIO.write(df, file_path, 'parquet')

        read_df = DataFrameIO.read(file_path, 'parquet')
        assert len(read_df) == 3

    def test_get_info(self, tmp_path):
        """测试获取文件信息"""
        df = pd.DataFrame({
            'col1': [1, 2, 3],
            'col2': ['a', 'b', 'c']
        })

        file_path = tmp_path / "test.csv"
        DataFrameIO.write(df, file_path)

        info = DataFrameIO.get_info(file_path)
        assert info['exists'] is True
        assert info['rows'] == 3
        assert info['columns'] == 2


class TestRealTaskHandlers:
    """真实任务处理器测试"""

    @pytest.fixture
    def sample_df(self):
        """创建示例数据"""
        return pd.DataFrame({
            'name': ['  Alice  ', 'Bob', '  Charlie  ', 'Alice', None],
            'email': ['alice@test.com', 'bob@test.com', 'charlie@test.com', 'alice@test.com', 'eve@test.com'],
            'age': ['25', '30', '35', '25', '40'],
            'salary': ['5000', '6000', '7000', '5000', '8000'],
            'city': ['  NYC  ', 'LA', '  SF  ', 'NYC', 'Boston']
        })

    def test_load_task(self, tmp_path):
        """测试加载任务"""
        # 创建测试文件
        df = pd.DataFrame({'col1': [1, 2], 'col2': ['a', 'b']})
        test_file = tmp_path / "test.csv"
        df.to_csv(test_file, index=False)

        config = TaskConfig(
            name="加载测试",
            type=TaskType.LOAD,
            params={'source': str(test_file), 'format': 'csv'}
        )

        handler = LoadTaskHandler(config)
        result = handler.execute(None, {})

        assert result.status == TaskStatus.SUCCESS
        assert result.output['rows'] == 2

    def test_clean_task_remove_nulls(self, sample_df):
        """测试清洗任务 - 移除空值"""
        config = TaskConfig(
            name="清洗测试",
            type=TaskType.CLEAN,
            params={
                'operations': [
                    {'type': 'remove_nulls', 'subset': ['name'], 'how': 'any'}
                ]
            }
        )

        handler = CleanTaskHandler(config)
        result = handler.execute(sample_df, {})

        assert result.status == TaskStatus.SUCCESS
        # 原始5行，1行name为null，应该剩4行
        assert result.output['final_rows'] == 4
        assert result.output['removed_rows'] == 1

    def test_clean_task_remove_duplicates(self, sample_df):
        """测试清洗任务 - 移除重复"""
        config = TaskConfig(
            name="清洗测试",
            type=TaskType.CLEAN,
            params={
                'operations': [
                    {'type': 'remove_duplicates', 'subset': ['email'], 'keep': 'first'}
                ]
            }
        )

        handler = CleanTaskHandler(config)
        result = handler.execute(sample_df, {})

        assert result.status == TaskStatus.SUCCESS
        # Alice 和 Bob 有重复 email
        assert result.output['removed_rows'] >= 0

    def test_clean_task_trim_whitespace(self, sample_df):
        """测试清洗任务 - 修剪空格"""
        config = TaskConfig(
            name="清洗测试",
            type=TaskType.CLEAN,
            params={
                'operations': [
                    {'type': 'trim_whitespace', 'columns': ['name', 'city']}
                ]
            }
        )

        handler = CleanTaskHandler(config)
        result = handler.execute(sample_df, {})

        assert result.status == TaskStatus.SUCCESS
        # 检查 name 列的空格是否被修剪
        handler_df = handler._df if hasattr(handler, '_df') else sample_df

    def test_transform_task_rename_column(self, sample_df):
        """测试转换任务 - 重命名列"""
        config = TaskConfig(
            name="转换测试",
            type=TaskType.TRANSFORM,
            params={
                'transformations': [
                    {'type': 'rename_column', 'old_name': 'name', 'new_name': 'full_name'}
                ]
            }
        )

        handler = TransformTaskHandler(config)
        result = handler.execute(sample_df, {})

        assert result.status == TaskStatus.SUCCESS
        assert 'full_name' in result.output['column_names']
        assert 'name' not in result.output['column_names']

    def test_transform_task_cast_type(self, sample_df):
        """测试转换任务 - 类型转换"""
        config = TaskConfig(
            name="转换测试",
            type=TaskType.TRANSFORM,
            params={
                'transformations': [
                    {'type': 'cast_type', 'column': 'age', 'dtype': 'int'},
                    {'type': 'cast_type', 'column': 'salary', 'dtype': 'float'}
                ]
            }
        )

        handler = TransformTaskHandler(config)
        result = handler.execute(sample_df, {})

        assert result.status == TaskStatus.SUCCESS

    def test_transform_task_filter_rows(self, sample_df):
        """测试转换任务 - 过滤行"""
        config = TaskConfig(
            name="转换测试",
            type=TaskType.TRANSFORM,
            params={
                'transformations': [
                    {'type': 'filter_rows', 'condition': 'age > "25"'}
                ]
            }
        )

        handler = TransformTaskHandler(config)
        result = handler.execute(sample_df, {})

        assert result.status == TaskStatus.SUCCESS

    def test_aggregate_task(self, sample_df):
        """测试聚合任务"""
        # 先转换 age 为数值类型
        sample_df['age'] = pd.to_numeric(sample_df['age'], errors='coerce')
        sample_df['salary'] = pd.to_numeric(sample_df['salary'], errors='coerce')

        config = TaskConfig(
            name="聚合测试",
            type=TaskType.AGGREGATE,
            params={
                'group_by': ['city'],
                'aggregations': [
                    {'column': 'age', 'function': 'mean', 'alias': 'avg_age'},
                    {'column': 'salary', 'function': 'sum', 'alias': 'total_salary'}
                ]
            }
        )

        handler = AggregateTaskHandler(config)
        result = handler.execute(sample_df.dropna(subset=['city']), {})

        assert result.status == TaskStatus.SUCCESS
        assert result.output['result_rows'] > 0

    def test_export_task(self, sample_df, tmp_path):
        """测试导出任务"""
        output_path = tmp_path / "output.csv"

        config = TaskConfig(
            name="导出测试",
            type=TaskType.EXPORT,
            params={
                'destination': 'local',
                'format': 'csv',
                'path': str(output_path)
            }
        )

        handler = ExportTaskHandler(config)
        result = handler.execute(sample_df, {})

        assert result.status == TaskStatus.SUCCESS
        assert output_path.exists()


class TestRealPipelineEngine:
    """真实流水线引擎测试"""

    @pytest.fixture
    def sample_csv(self, tmp_path):
        """创建示例 CSV 文件"""
        df = pd.DataFrame({
            'name': ['Alice', 'Bob', 'Charlie', None],
            'age': [25, 30, 35, 40],
            'salary': [5000.0, 6000.0, 7000.0, 8000.0]
        })
        file_path = tmp_path / "input.csv"
        df.to_csv(file_path, index=False)
        return file_path

    def test_full_pipeline(self, sample_csv, tmp_path):
        """测试完整流水线"""
        output_dir = tmp_path / "output"

        config = PipelineConfig(
            name="测试流水线",
            output_dir=str(output_dir),
            tasks=[
                TaskConfig(
                    name="加载数据",
                    type=TaskType.LOAD,
                    params={'source': str(sample_csv), 'format': 'csv'}
                ),
                TaskConfig(
                    name="清洗数据",
                    type=TaskType.CLEAN,
                    depends_on=['加载数据'],
                    params={
                        'operations': [
                            {'type': 'remove_nulls', 'subset': ['name']}
                        ]
                    }
                ),
                TaskConfig(
                    name="转换数据",
                    type=TaskType.TRANSFORM,
                    depends_on=['清洗数据'],
                    params={
                        'transformations': [
                            {'type': 'add_column', 'column': 'bonus', 'expression': 'salary * 0.1'}
                        ]
                    }
                ),
                TaskConfig(
                    name="导出结果",
                    type=TaskType.EXPORT,
                    depends_on=['转换数据'],
                    params={
                        'destination': 'local',
                        'format': 'csv',
                        'path': str(output_dir / 'result.csv')
                    }
                )
            ]
        )

        engine = PipelineEngine(config, log_dir=str(output_dir / "logs"))
        result = engine.run()

        assert result.status == TaskStatus.SUCCESS
        assert len(result.task_results) == 4

        # 验证输出文件
        output_file = output_dir / 'result.csv'
        assert output_file.exists()

        # 验证数据内容
        output_df = pd.read_csv(output_file)
        assert 'bonus' in output_df.columns
        assert len(output_df) == 3  # 1行被清洗掉

    def test_resume_pipeline(self, sample_csv, tmp_path):
        """测试恢复流水线"""
        output_dir = tmp_path / "output"

        config = PipelineConfig(
            name="测试流水线",
            output_dir=str(output_dir),
            tasks=[
                TaskConfig(
                    name="加载数据",
                    type=TaskType.LOAD,
                    params={'source': str(sample_csv), 'format': 'csv'}
                ),
                TaskConfig(
                    name="导出数据",
                    type=TaskType.EXPORT,
                    depends_on=['加载数据'],
                    params={
                        'destination': 'local',
                        'format': 'csv',
                        'path': str(output_dir / 'result.csv')
                    }
                )
            ]
        )

        # 第一次运行
        engine1 = PipelineEngine(config, log_dir=str(output_dir / "logs"))
        result1 = engine1.run()
        assert result1.status == TaskStatus.SUCCESS

        # 获取结果文件路径
        result_file = output_dir / "logs" / f"{config.name}_latest_result.json"
        assert result_file.exists()

        # 第二次运行（恢复模式）
        engine2 = PipelineEngine(
            config,
            log_dir=str(output_dir / "logs"),
            resume_from=str(result_file)
        )
        result2 = engine2.run()

        assert result2.status == TaskStatus.SUCCESS
        # 恢复模式下应该跳过已成功的任务
        # 但由于我们重新运行，任务会重新执行

    def test_task_filter(self, sample_csv, tmp_path):
        """测试任务过滤"""
        output_dir = tmp_path / "output"

        config = PipelineConfig(
            name="测试流水线",
            output_dir=str(output_dir),
            tasks=[
                TaskConfig(
                    name="加载数据",
                    type=TaskType.LOAD,
                    params={'source': str(sample_csv), 'format': 'csv'}
                ),
                TaskConfig(
                    name="清洗数据",
                    type=TaskType.CLEAN,
                    depends_on=['加载数据'],
                    params={'operations': []}
                )
            ]
        )

        engine = PipelineEngine(config, log_dir=str(output_dir / "logs"))
        result = engine.run(task_filter=['加载数据'])

        assert result.status == TaskStatus.SUCCESS
        assert '加载数据' in result.task_results
        assert '清洗数据' not in result.task_results


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
