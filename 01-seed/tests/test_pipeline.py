"""测试流水线执行"""

import os
import tempfile
import pytest
import csv

from datapipeline_cli.executor import TaskExecutor, PipelineExecutor
from datapipeline_cli.models import TaskConfig, TaskType, TaskStatus, PipelineConfig
from datapipeline_cli.data_processor import DataProcessor

class TestTaskExecutor:
    """测试任务执行器"""
    
    @pytest.fixture
    def task_executor(self):
        """任务执行器实例"""
        return TaskExecutor()
    
    @pytest.fixture
    def sample_csv_file(self):
        """创建临时 CSV 测试文件"""
        data = [
            {"user_id": "1", "event_type": "click", "duration": "10"},
            {"user_id": "2", "event_type": "view", "duration": "20"},
            {"user_id": "1", "event_type": "click", "duration": "15"},
            {"user_id": "3", "event_type": "", "duration": "5"},
        ]
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
            writer = csv.DictWriter(f, fieldnames=["user_id", "event_type", "duration"])
            writer.writeheader()
            writer.writerows(data)
        yield f.name
        os.unlink(f.name)
    
    def test_clean_handler(self, task_executor, sample_csv_file):
        """测试清洗处理器"""
        task = TaskConfig(
            name="测试清洗",
            type=TaskType.CLEAN,
            parameters={
                "input_file": sample_csv_file,
                "remove_duplicates": True,
                "drop_null_columns": ["event_type"],
                "min_records": 1
            }
        )
        
        context = {}
        result = task_executor.execute_task(task, context)
        
        assert result.status == TaskStatus.SUCCESS
        assert result.output['records_loaded'] == 4
        assert result.output['removed_duplicates'] == 0
        assert result.output['dropped_null_rows'] == 1
        assert f"{task.name}_data" in context
    
    def test_transform_handler(self, task_executor, sample_csv_file):
        """测试转换处理器"""
        task = TaskConfig(
            name="测试转换",
            type=TaskType.TRANSFORM,
            parameters={
                "input_file": sample_csv_file,
                "mappings": [
                    {"source": "user_id", "target": "user_hash", "transform": "md5"},
                    {"source": "duration", "target": "duration_int", "transform": "int"}
                ],
                "add_columns": [
                    {"name": "processed", "value": "true"}
                ]
            }
        )
        
        context = {}
        result = task_executor.execute_task(task, context)
        
        assert result.status == TaskStatus.SUCCESS
        assert result.output['transformations_applied'] == 2
        assert result.output['columns_added'] == 1
        assert f"{task.name}_data" in context
    
    def test_aggregate_handler(self, task_executor, sample_csv_file):
        """测试聚合处理器"""
        task = TaskConfig(
            name="测试聚合",
            type=TaskType.AGGREGATE,
            parameters={
                "input_file": sample_csv_file,
                "group_by": ["event_type"],
                "aggregations": [
                    {"column": "*", "function": "count", "alias": "count"},
                    {"column": "duration", "function": "sum", "alias": "total_duration"}
                ]
            }
        )
        
        context = {}
        result = task_executor.execute_task(task, context)
        
        assert result.status == TaskStatus.SUCCESS
        assert result.output['aggregated_groups'] > 0
        assert f"{task.name}_data" in context
    
    def test_export_handler(self, task_executor, sample_csv_file):
        """测试导出处理器"""
        with tempfile.TemporaryDirectory() as tmpdir:
            task = TaskConfig(
                name="测试导出",
                type=TaskType.EXPORT,
                parameters={
                    "input_file": sample_csv_file,
                    "output_path": tmpdir,
                    "filename": "test_output",
                    "formats": ["csv", "json"]
                }
            )
            
            context = {}
            result = task_executor.execute_task(task, context)
            
            assert result.status == TaskStatus.SUCCESS
            assert result.output['records_exported'] == 4
            assert result.output['files_written'] == 2
            
            csv_file = os.path.join(tmpdir, "test_output.csv")
            json_file = os.path.join(tmpdir, "test_output.json")
            assert os.path.exists(csv_file)
            assert os.path.exists(json_file)

class TestPipelineExecutor:
    """测试流水线执行器"""
    
    @pytest.fixture
    def pipeline_executor(self):
        """流水线执行器实例"""
        return PipelineExecutor()
    
    @pytest.fixture
    def sample_csv_file(self):
        """创建临时 CSV 测试文件"""
        data = [
            {"user_id": "1", "event_type": "click", "duration": "10"},
            {"user_id": "2", "event_type": "view", "duration": "20"},
            {"user_id": "3", "event_type": "purchase", "duration": "30"},
        ]
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
            writer = csv.DictWriter(f, fieldnames=["user_id", "event_type", "duration"])
            writer.writeheader()
            writer.writerows(data)
        yield f.name
        os.unlink(f.name)
    
    def test_execute_simple_pipeline(self, pipeline_executor, sample_csv_file, tmpdir):
        """测试执行简单流水线"""
        output_path = os.path.join(tmpdir, "output")
        
        tasks = [
            TaskConfig(
                name="数据清洗",
                type=TaskType.CLEAN,
                parameters={
                    "input_file": sample_csv_file,
                    "remove_duplicates": True
                }
            ),
            TaskConfig(
                name="数据转换",
                type=TaskType.TRANSFORM,
                dependencies=["数据清洗"],
                parameters={
                    "mappings": [
                        {"source": "duration", "target": "duration_sec", "transform": "int"}
                    ]
                }
            ),
            TaskConfig(
                name="结果导出",
                type=TaskType.EXPORT,
                dependencies=["数据转换"],
                parameters={
                    "output_path": output_path,
                    "filename": "final_result",
                    "formats": ["csv"]
                }
            )
        ]
        
        pipeline_config = PipelineConfig(
            name="测试流水线",
            version="1.0.0",
            description="测试用流水线",
            tasks=tasks
        )
        
        result = pipeline_executor.execute_pipeline(pipeline_config)
        
        assert result.status == TaskStatus.SUCCESS
        assert len(result.task_results) == 3
        assert result.summary['successful'] == 3
        assert result.summary['failed'] == 0
        
        output_file = os.path.join(output_path, "final_result.csv")
        assert os.path.exists(output_file)
    
    def test_pipeline_with_missing_input(self, pipeline_executor):
        """测试缺失输入文件的流水线"""
        tasks = [
            TaskConfig(
                name="数据清洗",
                type=TaskType.CLEAN,
                parameters={
                    "input_file": "/nonexistent/path/data.csv"
                }
            )
        ]
        
        pipeline_config = PipelineConfig(
            name="错误测试流水线",
            version="1.0.0",
            tasks=tasks
        )
        
        result = pipeline_executor.execute_pipeline(pipeline_config)
        
        assert result.status == TaskStatus.FAILED
        assert result.summary['failed'] == 1
    
    def test_pipeline_dependency_skip(self, pipeline_executor):
        """测试依赖失败时的任务跳过"""
        tasks = [
            TaskConfig(
                name="失败任务",
                type=TaskType.CLEAN,
                parameters={
                    "input_file": "/nonexistent/path/data.csv"
                }
            ),
            TaskConfig(
                name="依赖任务",
                type=TaskType.TRANSFORM,
                dependencies=["失败任务"],
                parameters={}
            )
        ]
        
        pipeline_config = PipelineConfig(
            name="依赖测试流水线",
            version="1.0.0",
            tasks=tasks
        )
        
        result = pipeline_executor.execute_pipeline(pipeline_config)
        
        assert result.status == TaskStatus.FAILED
        assert result.summary['failed'] == 1
        assert result.summary['skipped'] == 1
        
        skipped_task = next(t for t in result.summary['task_details'] if t['name'] == '依赖任务')
        assert skipped_task['status'] == 'skipped'
