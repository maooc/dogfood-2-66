"""
流水线引擎测试 - 适配真实数据执行
"""

import pytest
import tempfile
import os
import pandas as pd
from pathlib import Path

from datapipeline_cli.models import PipelineConfig, TaskConfig, TaskType, TaskStatus
from datapipeline_cli.pipeline_engine import PipelineEngine


class TestPipelineEngine:
    """流水线引擎测试类"""

    def create_simple_config_with_data(self, tmp_path):
        """创建带真实数据的测试配置"""
        # 创建测试数据文件
        data_file = tmp_path / "test_data.csv"
        df = pd.DataFrame({
            'a': [1, 2, 3, None, 5],
            'b': ['x', 'y', 'z', 'w', 'v'],
            'c': [10, 20, 30, 40, 50]
        })
        df.to_csv(data_file, index=False)

        output_dir = tmp_path / "output"
        output_dir.mkdir(exist_ok=True)

        return PipelineConfig(
            name="测试流水线",
            output_dir=str(output_dir),
            tasks=[
                TaskConfig(
                    name="加载数据",
                    type=TaskType.LOAD,
                    params={"source": str(data_file), "format": "csv"}
                ),
                TaskConfig(
                    name="数据清洗",
                    type=TaskType.CLEAN,
                    depends_on=["加载数据"],
                    params={"operations": [{"type": "remove_nulls", "how": "any"}]}
                ),
                TaskConfig(
                    name="数据转换",
                    type=TaskType.TRANSFORM,
                    depends_on=["数据清洗"],
                    params={"transformations": [{"type": "rename_column", "old_name": "a", "new_name": "col_a"}]}
                )
            ]
        )

    def test_topological_sort(self, tmp_path):
        """测试拓扑排序"""
        config = self.create_simple_config_with_data(tmp_path)
        engine = PipelineEngine(config)

        # 通过运行测试执行顺序
        result = engine.run()

        assert result.status == TaskStatus.SUCCESS
        assert "加载数据" in result.task_results
        assert "数据清洗" in result.task_results
        assert "数据转换" in result.task_results
        assert result.task_results["加载数据"].status == TaskStatus.SUCCESS
        assert result.task_results["数据清洗"].status == TaskStatus.SUCCESS
        assert result.task_results["数据转换"].status == TaskStatus.SUCCESS

    def test_task_filter(self, tmp_path):
        """测试任务过滤"""
        config = self.create_simple_config_with_data(tmp_path)
        engine = PipelineEngine(config)

        result = engine.run(task_filter=["加载数据"])

        assert result.status == TaskStatus.SUCCESS
        assert "加载数据" in result.task_results
        assert "数据清洗" not in result.task_results

    def test_disabled_task(self, tmp_path):
        """测试禁用任务"""
        data_file = tmp_path / "test_data.csv"
        df = pd.DataFrame({'a': [1, 2, 3], 'b': ['x', 'y', 'z']})
        df.to_csv(data_file, index=False)

        output_dir = tmp_path / "output"
        output_dir.mkdir(exist_ok=True)

        config = PipelineConfig(
            name="测试流水线",
            output_dir=str(output_dir),
            tasks=[
                TaskConfig(
                    name="任务1",
                    type=TaskType.LOAD,
                    enabled=False,
                    params={"source": str(data_file), "format": "csv"}
                ),
                TaskConfig(
                    name="任务2",
                    type=TaskType.LOAD,
                    params={"source": str(data_file), "format": "csv"}
                )
            ]
        )
        engine = PipelineEngine(config)
        result = engine.run()

        assert result.status == TaskStatus.SUCCESS
        assert "任务1" not in result.task_results
        assert "任务2" in result.task_results

    def test_list_tasks(self, tmp_path):
        """测试列出任务"""
        config = self.create_simple_config_with_data(tmp_path)
        engine = PipelineEngine(config)
        tasks = engine.list_tasks()

        assert len(tasks) == 3
        assert tasks[0]["name"] == "加载数据"
        assert tasks[0]["type"] == "load"
        assert tasks[1]["name"] == "数据清洗"
        assert tasks[1]["depends_on"] == ["加载数据"]

    def test_execution_summary(self, tmp_path):
        """测试执行摘要"""
        config = self.create_simple_config_with_data(tmp_path)
        engine = PipelineEngine(config)
        result = engine.run()

        summary = result.summary
        assert summary["total_tasks"] == 3
        assert summary["success"] == 3
        assert summary["failed"] == 0
        assert summary["success_rate"] == "100.0%"


class TestPipelineRetry:
    """重试机制测试"""

    def test_retry_mechanism(self, tmp_path):
        """测试重试机制"""
        data_file = tmp_path / "test_data.csv"
        df = pd.DataFrame({'a': [1, 2, 3], 'b': ['x', 'y', 'z']})
        df.to_csv(data_file, index=False)

        output_dir = tmp_path / "output"
        output_dir.mkdir(exist_ok=True)

        config = PipelineConfig(
            name="重试测试流水线",
            output_dir=str(output_dir),
            tasks=[
                TaskConfig(
                    name="加载数据",
                    type=TaskType.LOAD,
                    params={"source": str(data_file), "format": "csv"}
                ),
                TaskConfig(
                    name="总是失败的任务",
                    type=TaskType.CUSTOM,
                    depends_on=["加载数据"],
                    retry_count=2,
                    retry_delay=0,
                    params={
                        "script": "raise ValueError('故意失败')"
                    }
                )
            ]
        )
        engine = PipelineEngine(config)
        result = engine.run()

        assert result.status == TaskStatus.FAILED
        assert "总是失败的任务" in result.task_results
        failed_task = result.task_results["总是失败的任务"]
        assert failed_task.status == TaskStatus.FAILED
        assert failed_task.retry_attempts == 2
