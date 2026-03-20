import logging
import time
import json
import uuid
from pathlib import Path
from datetime import datetime
from typing import Dict, List, Optional, Set, Any
from collections import defaultdict

from .models import (
    PipelineConfig,
    TaskConfig,
    TaskResult,
    TaskStatus,
    TaskType,
    PipelineResult,
)


class ResultManager:
    def __init__(self, result_dir: str, pipeline_name: str):
        self.result_dir = Path(result_dir)
        self.result_dir.mkdir(parents=True, exist_ok=True)
        self.pipeline_name = pipeline_name
        self.run_id = datetime.now().strftime("%Y%m%d_%H%M%S") + "_" + uuid.uuid4().hex[:6]
        self.result_file = self.result_dir / f"{pipeline_name}_{self.run_id}.json"
    
    def save(self, result: PipelineResult) -> Path:
        result.run_id = self.run_id
        data = result.model_dump(mode='json')
        with open(self.result_file, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        return self.result_file
    
    def load(self, result_file: Optional[Path] = None) -> Optional[PipelineResult]:
        target = result_file or self.result_file
        if not target.exists():
            return None
        with open(target, "r", encoding="utf-8") as f:
            data = json.load(f)
        return PipelineResult(**data)
    
    def get_latest_result(self) -> Optional[PipelineResult]:
        result_files = sorted(
            self.result_dir.glob(f"{self.pipeline_name}_*.json"),
            key=lambda x: x.stat().st_mtime,
            reverse=True
        )
        if not result_files:
            return None
        return self.load(result_files[0])
    
    def get_result_file(self) -> Path:
        return self.result_file


class TaskExecutor:
    def __init__(self, task: TaskConfig):
        self.task = task
    
    def execute(self, params: Dict[str, Any]) -> Dict[str, Any]:
        handlers = {
            TaskType.CLEAN: self._execute_clean,
            TaskType.TRANSFORM: self._execute_transform,
            TaskType.AGGREGATE: self._execute_aggregate,
            TaskType.EXPORT: self._execute_export,
        }
        handler = handlers.get(self.task.type, self._execute_generic)
        return handler(params)
    
    def _execute_clean(self, params: Dict[str, Any]) -> Dict[str, Any]:
        input_file = params.get("input_file")
        output_file = params.get("output_file")
        remove_nulls = params.get("remove_nulls", True)
        remove_duplicates = params.get("remove_duplicates", True)
        
        result = {
            "input_file": input_file,
            "output_file": output_file,
            "records_before": 0,
            "records_after": 0,
            "nulls_removed": 0,
            "duplicates_removed": 0,
        }
        
        if input_file and Path(input_file).exists():
            with open(input_file, "r") as f:
                data = json.load(f)
            
            if isinstance(data, list):
                result["records_before"] = len(data)
                
                if remove_nulls:
                    original_len = len(data)
                    data = [item for item in data if item is not None and (not isinstance(item, dict) or all(v is not None for v in item.values()))]
                    result["nulls_removed"] = original_len - len(data)
                
                if remove_duplicates:
                    original_len = len(data)
                    seen = set()
                    unique_data = []
                    for item in data:
                        item_str = json.dumps(item, sort_keys=True)
                        if item_str not in seen:
                            seen.add(item_str)
                            unique_data.append(item)
                    data = unique_data
                    result["duplicates_removed"] = original_len - len(data)
                
                result["records_after"] = len(data)
                
                if output_file:
                    Path(output_file).parent.mkdir(parents=True, exist_ok=True)
                    with open(output_file, "w") as f:
                        json.dump(data, f, indent=2)
        
        return result
    
    def _execute_transform(self, params: Dict[str, Any]) -> Dict[str, Any]:
        input_file = params.get("input_file")
        output_file = params.get("output_file")
        transformations = params.get("transformations", [])
        
        result = {
            "input_file": input_file,
            "output_file": output_file,
            "records_processed": 0,
            "transformations_applied": len(transformations),
        }
        
        if input_file and Path(input_file).exists():
            with open(input_file, "r") as f:
                data = json.load(f)
            
            if isinstance(data, list):
                for transform in transformations:
                    transform_type = transform.get("type")
                    if transform_type == "rename_field":
                        old_name = transform.get("from")
                        new_name = transform.get("to")
                        for item in data:
                            if isinstance(item, dict) and old_name in item:
                                item[new_name] = item.pop(old_name)
                    elif transform_type == "add_field":
                        field_name = transform.get("name")
                        field_value = transform.get("value")
                        for item in data:
                            if isinstance(item, dict):
                                item[field_name] = field_value
                    elif transform_type == "remove_field":
                        field_name = transform.get("name")
                        for item in data:
                            if isinstance(item, dict) and field_name in item:
                                del item[field_name]
                
                result["records_processed"] = len(data)
                
                if output_file:
                    Path(output_file).parent.mkdir(parents=True, exist_ok=True)
                    with open(output_file, "w") as f:
                        json.dump(data, f, indent=2)
        
        return result
    
    def _execute_aggregate(self, params: Dict[str, Any]) -> Dict[str, Any]:
        input_file = params.get("input_file")
        output_file = params.get("output_file")
        group_by = params.get("group_by", [])
        aggregations = params.get("aggregations", [])
        
        result = {
            "input_file": input_file,
            "output_file": output_file,
            "input_records": 0,
            "output_groups": 0,
            "aggregations": aggregations,
        }
        
        if input_file and Path(input_file).exists():
            with open(input_file, "r") as f:
                data = json.load(f)
            
            if isinstance(data, list) and group_by:
                result["input_records"] = len(data)
                
                groups = defaultdict(list)
                for item in data:
                    if isinstance(item, dict):
                        key_parts = []
                        for field in group_by:
                            key_parts.append(str(item.get(field, "")))
                        key = "|".join(key_parts)
                        groups[key].append(item)
                
                aggregated = []
                for key, items in groups.items():
                    agg_item = {}
                    key_parts = key.split("|")
                    for i, field in enumerate(group_by):
                        agg_item[field] = key_parts[i] if i < len(key_parts) else ""
                    
                    for agg in aggregations:
                        field = agg.get("field")
                        op = agg.get("operation")
                        as_field = agg.get("as", f"{field}_{op}")
                        
                        values = [item.get(field, 0) for item in items if isinstance(item, dict)]
                        numeric_values = [v for v in values if isinstance(v, (int, float))]
                        
                        if op == "sum":
                            agg_item[as_field] = sum(numeric_values) if numeric_values else 0
                        elif op == "avg":
                            agg_item[as_field] = sum(numeric_values) / len(numeric_values) if numeric_values else 0
                        elif op == "count":
                            agg_item[as_field] = len(items)
                        elif op == "min":
                            agg_item[as_field] = min(numeric_values) if numeric_values else None
                        elif op == "max":
                            agg_item[as_field] = max(numeric_values) if numeric_values else None
                    
                    aggregated.append(agg_item)
                
                result["output_groups"] = len(aggregated)
                
                if output_file:
                    Path(output_file).parent.mkdir(parents=True, exist_ok=True)
                    with open(output_file, "w") as f:
                        json.dump(aggregated, f, indent=2)
        
        return result
    
    def _execute_export(self, params: Dict[str, Any]) -> Dict[str, Any]:
        input_file = params.get("input_file")
        output_file = params.get("output_file")
        format_type = params.get("format", "json")
        
        result = {
            "input_file": input_file,
            "output_file": output_file,
            "format": format_type,
            "records_exported": 0,
        }
        
        if input_file and Path(input_file).exists():
            with open(input_file, "r") as f:
                data = json.load(f)
            
            if isinstance(data, list):
                result["records_exported"] = len(data)
                
                if output_file:
                    Path(output_file).parent.mkdir(parents=True, exist_ok=True)
                    
                    if format_type == "json":
                        with open(output_file, "w") as f:
                            json.dump(data, f, indent=2)
                    elif format_type == "csv":
                        import csv
                        if data and isinstance(data[0], dict):
                            with open(output_file, "w", newline="") as f:
                                writer = csv.DictWriter(f, fieldnames=data[0].keys())
                                writer.writeheader()
                                writer.writerows(data)
        
        return result
    
    def _execute_generic(self, params: Dict[str, Any]) -> Dict[str, Any]:
        return {"status": "completed", "params": params}


class PipelineLogger:
    def __init__(self, log_dir: str, pipeline_name: str):
        self.log_dir = Path(log_dir)
        self.log_dir.mkdir(parents=True, exist_ok=True)
        
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.log_file = self.log_dir / f"{pipeline_name}_{timestamp}.log"
        
        self.logger = logging.getLogger(f"pipeline_{pipeline_name}_{timestamp}")
        self.logger.setLevel(logging.DEBUG)
        
        if self.logger.handlers:
            self.logger.handlers.clear()
        
        file_handler = logging.FileHandler(self.log_file, encoding="utf-8")
        file_handler.setLevel(logging.DEBUG)
        file_formatter = logging.Formatter(
            "%(asctime)s - %(levelname)s - %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )
        file_handler.setFormatter(file_formatter)
        self.logger.addHandler(file_handler)
        
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)
        console_formatter = logging.Formatter("%(levelname)s: %(message)s")
        console_handler.setFormatter(console_formatter)
        self.logger.addHandler(console_handler)
    
    def info(self, message: str):
        self.logger.info(message)
    
    def error(self, message: str):
        self.logger.error(message)
    
    def debug(self, message: str):
        self.logger.debug(message)
    
    def warning(self, message: str):
        self.logger.warning(message)


class PipelineEngine:
    def __init__(self, config: PipelineConfig):
        self.config = config
        self.logger: Optional[PipelineLogger] = None
        self.result_manager: Optional[ResultManager] = None
        self.results: Dict[str, TaskResult] = {}
        self.task_outputs: Dict[str, Dict[str, Any]] = {}
    
    def _get_execution_order(self) -> List[str]:
        in_degree = defaultdict(int)
        graph = defaultdict(list)
        
        task_map = {task.id: task for task in self.config.tasks}
        
        for task in self.config.tasks:
            for dep in task.dependencies:
                graph[dep].append(task.id)
                in_degree[task.id] += 1
        
        queue = [task.id for task in self.config.tasks if in_degree[task.id] == 0]
        order = []
        
        while queue:
            current = queue.pop(0)
            order.append(current)
            
            for neighbor in graph[current]:
                in_degree[neighbor] -= 1
                if in_degree[neighbor] == 0:
                    queue.append(neighbor)
        
        return order
    
    def _get_downstream_tasks(self, task_id: str) -> Set[str]:
        downstream = set()
        to_check = [task_id]
        
        while to_check:
            current = to_check.pop(0)
            for task in self.config.tasks:
                if current in task.dependencies and task.id not in downstream:
                    downstream.add(task.id)
                    to_check.append(task.id)
        
        return downstream
    
    def _should_skip_task(self, task: TaskConfig) -> bool:
        for dep_id in task.dependencies:
            if dep_id in self.results:
                if self.results[dep_id].status != TaskStatus.SUCCESS:
                    return True
        return False
    
    def _execute_task_with_retry(self, task: TaskConfig) -> TaskResult:
        result = TaskResult(
            task_id=task.id,
            status=TaskStatus.PENDING,
        )
        
        if not task.enabled:
            result.status = TaskStatus.SKIPPED
            return result
        
        if self._should_skip_task(task):
            result.status = TaskStatus.SKIPPED
            self.logger.warning(f"Task '{task.id}' skipped due to failed dependencies")
            return result
        
        executor = TaskExecutor(task)
        params = dict(task.params)
        
        for dep_id in task.dependencies:
            if dep_id in self.task_outputs:
                params[f"_{dep_id}_output"] = self.task_outputs[dep_id]
        
        max_retries = task.retry.max_retries
        retry_delay = task.retry.retry_delay
        
        for attempt in range(max_retries + 1):
            result.start_time = datetime.now()
            result.status = TaskStatus.RUNNING
            
            try:
                self.logger.info(f"Executing task '{task.id}' (attempt {attempt + 1}/{max_retries + 1})")
                
                output = executor.execute(params)
                
                result.end_time = datetime.now()
                result.duration_seconds = (result.end_time - result.start_time).total_seconds()
                result.status = TaskStatus.SUCCESS
                result.output = output
                result.retries = attempt
                
                if output.get("output_file"):
                    result.output_file = output["output_file"]
                
                self.task_outputs[task.id] = output
                self.logger.info(f"Task '{task.id}' completed successfully in {result.duration_seconds:.2f}s")
                
                return result
                
            except Exception as e:
                result.end_time = datetime.now()
                result.duration_seconds = (result.end_time - result.start_time).total_seconds()
                result.error_message = str(e)
                result.retries = attempt
                
                if attempt < max_retries:
                    delay = retry_delay
                    if task.retry.exponential_backoff:
                        delay = retry_delay * (2 ** attempt)
                    
                    self.logger.warning(
                        f"Task '{task.id}' failed (attempt {attempt + 1}/{max_retries + 1}): {e}. "
                        f"Retrying in {delay}s..."
                    )
                    time.sleep(delay)
                else:
                    result.status = TaskStatus.FAILED
                    self.logger.error(f"Task '{task.id}' failed after {max_retries + 1} attempts: {e}")
                    return result
        
        return result
    
    def run(self, dry_run: bool = False, resume_from: Optional[str] = None) -> PipelineResult:
        self.logger = PipelineLogger(self.config.log_dir, self.config.name)
        self.result_manager = ResultManager(self.config.result_dir, self.config.name)
        
        pipeline_result = PipelineResult(
            pipeline_name=self.config.name,
            start_time=datetime.now(),
        )
        
        self.logger.info(f"Starting pipeline: {self.config.name}")
        self.logger.info(f"Total tasks: {len(self.config.tasks)}")
        
        tasks_to_run = set(task.id for task in self.config.tasks)
        
        if resume_from:
            previous_result = self.result_manager.load(Path(resume_from)) if Path(resume_from).exists() else None
            if previous_result:
                self.logger.info(f"Resuming from previous run: {resume_from}")
                pipeline_result.resumed_from = resume_from
                
                for task_id, task_result in previous_result.task_results.items():
                    if task_result.status == TaskStatus.SUCCESS:
                        self.results[task_id] = task_result
                        self.task_outputs[task_id] = task_result.output or {}
                        tasks_to_run.discard(task_id)
                        self.logger.info(f"Skipping completed task: {task_id}")
                
                failed_tasks = [
                    task_id for task_id, task_result in previous_result.task_results.items()
                    if task_result.status == TaskStatus.FAILED
                ]
                
                for failed_task in failed_tasks:
                    downstream = self._get_downstream_tasks(failed_task)
                    tasks_to_run.update(downstream)
                    tasks_to_run.add(failed_task)
        
        if dry_run:
            self.logger.info("Dry run mode - no tasks will be executed")
            for task in self.config.tasks:
                self.logger.info(f"  - {task.id}: {task.name} ({task.type.value})")
                if task.dependencies:
                    self.logger.info(f"    Dependencies: {', '.join(task.dependencies)}")
            
            pipeline_result.end_time = datetime.now()
            pipeline_result.duration_seconds = (pipeline_result.end_time - pipeline_result.start_time).total_seconds()
            pipeline_result.total_tasks = len(self.config.tasks)
            pipeline_result.success = True
            return pipeline_result
        
        execution_order = self._get_execution_order()
        filtered_order = [t for t in execution_order if t in tasks_to_run]
        
        if filtered_order:
            self.logger.info(f"Execution order: {' -> '.join(filtered_order)}")
        
        for task_id in filtered_order:
            task = next((t for t in self.config.tasks if t.id == task_id), None)
            if task:
                result = self._execute_task_with_retry(task)
                self.results[task_id] = result
                pipeline_result.task_results[task_id] = result
        
        for task_id, task_result in self.results.items():
            if task_result.status not in [TaskStatus.SUCCESS]:
                pipeline_result.task_results[task_id] = task_result
        
        pipeline_result.end_time = datetime.now()
        pipeline_result.duration_seconds = (pipeline_result.end_time - pipeline_result.start_time).total_seconds()
        pipeline_result.total_tasks = len(self.config.tasks)
        
        for result in self.results.values():
            if result.status == TaskStatus.SUCCESS:
                pipeline_result.successful_tasks += 1
            elif result.status == TaskStatus.FAILED:
                pipeline_result.failed_tasks += 1
            elif result.status == TaskStatus.SKIPPED:
                pipeline_result.skipped_tasks += 1
        
        pipeline_result.success = pipeline_result.failed_tasks == 0
        
        result_file = self.result_manager.save(pipeline_result)
        
        self.logger.info(pipeline_result.get_summary())
        self.logger.info(f"Log file: {self.logger.log_file}")
        self.logger.info(f"Result file: {result_file}")
        
        return pipeline_result
