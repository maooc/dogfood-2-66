import pytest
import json
from pathlib import Path

from datapipeline_cli.config import ConfigLoader
from datapipeline_cli.models import TaskType, TaskStatus, TaskConfig, RetryConfig
from datapipeline_cli.engine import PipelineEngine, TaskExecutor, ResultManager


class TestConfigLoader:
    def test_load_valid_config(self, tmp_path):
        config_content = """
name: test_pipeline
version: "1.0.0"
tasks:
  - id: task1
    name: Test Task
    type: clean
    params:
      input_file: "test.json"
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        
        assert config.name == "test_pipeline"
        assert config.version == "1.0.0"
        assert len(config.tasks) == 1
        assert config.tasks[0].id == "task1"
        assert config.tasks[0].type == TaskType.CLEAN
    
    def test_validate_config_no_errors(self, tmp_path):
        config_content = """
name: test_pipeline
tasks:
  - id: task1
    name: Task 1
    type: clean
  - id: task2
    name: Task 2
    type: transform
    dependencies:
      - task1
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        errors = ConfigLoader.validate_config(config)
        
        assert len(errors) == 0
    
    def test_validate_config_unknown_dependency(self, tmp_path):
        config_content = """
name: test_pipeline
tasks:
  - id: task1
    name: Task 1
    type: clean
    dependencies:
      - unknown_task
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        errors = ConfigLoader.validate_config(config)
        
        assert len(errors) > 0
        assert any("unknown dependency" in e.lower() for e in errors)
    
    def test_validate_config_circular_dependency(self, tmp_path):
        config_content = """
name: test_pipeline
tasks:
  - id: task1
    name: Task 1
    type: clean
    dependencies:
      - task2
  - id: task2
    name: Task 2
    type: transform
    dependencies:
      - task1
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        errors = ConfigLoader.validate_config(config)
        
        assert len(errors) > 0
        assert any("circular" in e.lower() for e in errors)
    
    def test_variable_resolution(self, tmp_path):
        config_content = """
name: test_pipeline
variables:
  input_dir: "/data/input"
  output_dir: "/data/output"
  file_prefix: "sales"
tasks:
  - id: task1
    name: Test Task
    type: clean
    params:
      input_file: "${input_dir}/${file_prefix}.json"
      output_file: "${output_dir}/${file_prefix}_clean.json"
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        
        assert config.variables["input_dir"] == "/data/input"
        assert config.tasks[0].params["input_file"] == "/data/input/sales.json"
        assert config.tasks[0].params["output_file"] == "/data/output/sales_clean.json"
    
    def test_nested_variable_resolution(self, tmp_path):
        config_content = """
name: test_pipeline
variables:
  base_dir: "/data"
  input_dir: "${base_dir}/input"
tasks:
  - id: task1
    name: Test Task
    type: clean
    params:
      input_file: "${input_dir}/data.json"
      nested:
        path: "${input_dir}/nested"
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        
        assert config.tasks[0].params["input_file"] == "${base_dir}/input/data.json"
        assert config.tasks[0].params["nested"]["path"] == "${base_dir}/input/nested"


class TestTaskExecutor:
    def test_execute_clean(self, tmp_path):
        input_data = [
            {"id": 1, "value": "a"},
            None,
            {"id": 1, "value": "a"},
            {"id": 2, "value": "b"},
        ]
        
        input_file = tmp_path / "input.json"
        output_file = tmp_path / "output.json"
        
        with open(input_file, "w") as f:
            json.dump(input_data, f)
        
        task = TaskConfig(
            id="test_clean",
            name="Test Clean",
            type=TaskType.CLEAN,
            retry=RetryConfig(),
            params={
                "input_file": str(input_file),
                "output_file": str(output_file),
                "remove_nulls": True,
                "remove_duplicates": True,
            }
        )
        
        executor = TaskExecutor(task)
        result = executor.execute(task.params)
        
        assert result["records_before"] == 4
        assert result["records_after"] == 2
        assert result["nulls_removed"] == 1
        assert result["duplicates_removed"] == 1
    
    def test_execute_transform(self, tmp_path):
        input_data = [
            {"old_name": "value1", "keep": "data"},
            {"old_name": "value2", "keep": "data"},
        ]
        
        input_file = tmp_path / "input.json"
        output_file = tmp_path / "output.json"
        
        with open(input_file, "w") as f:
            json.dump(input_data, f)
        
        task = TaskConfig(
            id="test_transform",
            name="Test Transform",
            type=TaskType.TRANSFORM,
            retry=RetryConfig(),
            params={
                "input_file": str(input_file),
                "output_file": str(output_file),
                "transformations": [
                    {"type": "rename_field", "from": "old_name", "to": "new_name"},
                    {"type": "add_field", "name": "added", "value": "test"},
                ]
            }
        )
        
        executor = TaskExecutor(task)
        result = executor.execute(task.params)
        
        assert result["records_processed"] == 2
        assert result["transformations_applied"] == 2
        
        with open(output_file) as f:
            output_data = json.load(f)
        
        assert "new_name" in output_data[0]
        assert "old_name" not in output_data[0]
        assert output_data[0]["added"] == "test"
    
    def test_execute_aggregate(self, tmp_path):
        input_data = [
            {"category": "A", "amount": 100},
            {"category": "A", "amount": 200},
            {"category": "B", "amount": 150},
            {"category": "B", "amount": 250},
        ]
        
        input_file = tmp_path / "input.json"
        output_file = tmp_path / "output.json"
        
        with open(input_file, "w") as f:
            json.dump(input_data, f)
        
        task = TaskConfig(
            id="test_aggregate",
            name="Test Aggregate",
            type=TaskType.AGGREGATE,
            retry=RetryConfig(),
            params={
                "input_file": str(input_file),
                "output_file": str(output_file),
                "group_by": ["category"],
                "aggregations": [
                    {"field": "amount", "operation": "sum", "as": "total"},
                    {"field": "amount", "operation": "avg", "as": "average"},
                    {"field": "amount", "operation": "count", "as": "count"},
                ]
            }
        )
        
        executor = TaskExecutor(task)
        result = executor.execute(task.params)
        
        assert result["input_records"] == 4
        assert result["output_groups"] == 2
        
        with open(output_file) as f:
            output_data = json.load(f)
        
        category_a = next(item for item in output_data if item["category"] == "A")
        assert category_a["total"] == 300
        assert category_a["average"] == 150
        assert category_a["count"] == 2
    
    def test_execute_export_json(self, tmp_path):
        input_data = [
            {"id": 1, "name": "A"},
            {"id": 2, "name": "B"},
        ]
        
        input_file = tmp_path / "input.json"
        output_file = tmp_path / "output.json"
        
        with open(input_file, "w") as f:
            json.dump(input_data, f)
        
        task = TaskConfig(
            id="test_export",
            name="Test Export",
            type=TaskType.EXPORT,
            retry=RetryConfig(),
            params={
                "input_file": str(input_file),
                "output_file": str(output_file),
                "format": "json",
            }
        )
        
        executor = TaskExecutor(task)
        result = executor.execute(task.params)
        
        assert result["records_exported"] == 2
        assert output_file.exists()
    
    def test_execute_export_csv(self, tmp_path):
        input_data = [
            {"id": 1, "name": "A"},
            {"id": 2, "name": "B"},
        ]
        
        input_file = tmp_path / "input.json"
        output_file = tmp_path / "output.csv"
        
        with open(input_file, "w") as f:
            json.dump(input_data, f)
        
        task = TaskConfig(
            id="test_export",
            name="Test Export",
            type=TaskType.EXPORT,
            retry=RetryConfig(),
            params={
                "input_file": str(input_file),
                "output_file": str(output_file),
                "format": "csv",
            }
        )
        
        executor = TaskExecutor(task)
        result = executor.execute(task.params)
        
        assert result["records_exported"] == 2
        assert output_file.exists()
        
        with open(output_file) as f:
            content = f.read()
        assert "id,name" in content


class TestPipelineEngine:
    def test_dry_run(self, tmp_path):
        config_content = """
name: test_pipeline
output_dir: "./output"
log_dir: "./logs"
result_dir: "./results"
tasks:
  - id: task1
    name: Task 1
    type: clean
    params:
      input_file: "test.json"
  - id: task2
    name: Task 2
    type: transform
    dependencies:
      - task1
    params:
      input_file: "test.json"
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        engine = PipelineEngine(config)
        result = engine.run(dry_run=True)
        
        assert result.success is True
        assert result.total_tasks == 2
        assert len(result.task_results) == 0
    
    def test_execution_order(self, tmp_path):
        config_content = """
name: test_pipeline
output_dir: "./output"
log_dir: "./logs"
result_dir: "./results"
tasks:
  - id: task_a
    name: Task A
    type: clean
    params: {}
  - id: task_b
    name: Task B
    type: transform
    dependencies:
      - task_a
    params: {}
  - id: task_c
    name: Task C
    type: export
    dependencies:
      - task_b
    params: {}
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        engine = PipelineEngine(config)
        
        order = engine._get_execution_order()
        
        assert order.index("task_a") < order.index("task_b")
        assert order.index("task_b") < order.index("task_c")
    
    def test_downstream_tasks(self, tmp_path):
        config_content = """
name: test_pipeline
output_dir: "./output"
log_dir: "./logs"
result_dir: "./results"
tasks:
  - id: task_a
    name: Task A
    type: clean
    params: {}
  - id: task_b
    name: Task B
    type: transform
    dependencies:
      - task_a
    params: {}
  - id: task_c
    name: Task C
    type: export
    dependencies:
      - task_b
    params: {}
  - id: task_d
    name: Task D
    type: export
    dependencies:
      - task_a
    params: {}
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        engine = PipelineEngine(config)
        
        downstream = engine._get_downstream_tasks("task_a")
        
        assert "task_b" in downstream
        assert "task_c" in downstream
        assert "task_d" in downstream
        assert "task_a" not in downstream
    
    def test_full_pipeline_execution(self, tmp_path):
        input_data = [
            {"id": 1, "value": "a"},
            {"id": 2, "value": "b"},
        ]
        
        input_file = tmp_path / "input.json"
        with open(input_file, "w") as f:
            json.dump(input_data, f)
        
        config_content = f"""
name: test_pipeline
output_dir: "{tmp_path}/output"
log_dir: "{tmp_path}/logs"
result_dir: "{tmp_path}/results"
tasks:
  - id: clean_task
    name: Clean Task
    type: clean
    params:
      input_file: "{input_file}"
      output_file: "{tmp_path}/output/cleaned.json"
      remove_nulls: true
      remove_duplicates: true
  - id: export_task
    name: Export Task
    type: export
    dependencies:
      - clean_task
    params:
      input_file: "{tmp_path}/output/cleaned.json"
      output_file: "{tmp_path}/output/final.json"
      format: json
"""
        config_file = tmp_path / "test.yaml"
        config_file.write_text(config_content)
        
        config = ConfigLoader.load(config_file)
        engine = PipelineEngine(config)
        result = engine.run()
        
        assert result.success is True
        assert result.total_tasks == 2
        assert result.successful_tasks == 2
        assert result.failed_tasks == 0
        assert Path(tmp_path / "output/final.json").exists()


class TestResultManager:
    def test_save_and_load_result(self, tmp_path):
        from datapipeline_cli.models import PipelineResult, TaskResult
        from datetime import datetime
        
        result_manager = ResultManager(str(tmp_path), "test_pipeline")
        
        result = PipelineResult(
            pipeline_name="test_pipeline",
            start_time=datetime.now(),
            end_time=datetime.now(),
            duration_seconds=1.5,
            total_tasks=2,
            successful_tasks=2,
            failed_tasks=0,
            skipped_tasks=0,
            success=True,
            task_results={
                "task1": TaskResult(
                    task_id="task1",
                    status=TaskStatus.SUCCESS,
                    duration_seconds=0.5,
                )
            }
        )
        
        result_file = result_manager.save(result)
        assert result_file.exists()
        
        loaded = result_manager.load(result_file)
        assert loaded is not None
        assert loaded.pipeline_name == "test_pipeline"
        assert loaded.success is True
        assert loaded.run_id is not None
        assert "task1" in loaded.task_results
    
    def test_get_latest_result(self, tmp_path):
        from datapipeline_cli.models import PipelineResult
        from datetime import datetime
        import time
        
        result_manager1 = ResultManager(str(tmp_path), "test_pipeline")
        result1 = PipelineResult(
            pipeline_name="test_pipeline",
            start_time=datetime.now(),
            success=True,
        )
        result_manager1.save(result1)
        
        time.sleep(0.1)
        
        result_manager2 = ResultManager(str(tmp_path), "test_pipeline")
        result2 = PipelineResult(
            pipeline_name="test_pipeline",
            start_time=datetime.now(),
            success=False,
        )
        result_manager2.save(result2)
        
        latest = result_manager2.get_latest_result()
        assert latest is not None
        assert latest.success is False


class TestModels:
    def test_task_status_enum(self):
        assert TaskStatus.SUCCESS.value == "success"
        assert TaskStatus.FAILED.value == "failed"
        assert TaskStatus.PENDING.value == "pending"
        assert TaskStatus.RUNNING.value == "running"
        assert TaskStatus.SKIPPED.value == "skipped"
    
    def test_task_type_enum(self):
        assert TaskType.CLEAN.value == "clean"
        assert TaskType.TRANSFORM.value == "transform"
        assert TaskType.AGGREGATE.value == "aggregate"
        assert TaskType.EXPORT.value == "export"
    
    def test_retry_config_defaults(self):
        retry = RetryConfig()
        assert retry.max_retries == 3
        assert retry.retry_delay == 1.0
        assert retry.exponential_backoff is True
    
    def test_task_config_defaults(self):
        task = TaskConfig(
            id="test",
            name="Test",
            type=TaskType.CLEAN,
        )
        assert task.enabled is True
        assert task.dependencies == []
        assert task.params == {}
    
    def test_pipeline_result_summary(self):
        from datapipeline_cli.models import PipelineResult
        from datetime import datetime
        
        result = PipelineResult(
            pipeline_name="test",
            start_time=datetime.now(),
            duration_seconds=1.5,
            total_tasks=3,
            successful_tasks=2,
            failed_tasks=1,
            skipped_tasks=0,
            success=False,
            run_id="test_run_123",
        )
        
        summary = result.get_summary()
        assert "test" in summary
        assert "test_run_123" in summary
        assert "FAILED" in summary
