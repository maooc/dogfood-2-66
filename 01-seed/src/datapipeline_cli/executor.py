"""任务执行器模块"""

import os
import time
import logging
from collections import defaultdict
from datetime import datetime
from typing import Dict, Any, List, Callable, Optional

from .exceptions import TaskError, DependencyError
from .models import TaskConfig, TaskResult, TaskStatus, PipelineConfig, PipelineResult
from .data_processor import DataProcessor

logger = logging.getLogger(__name__)

class TaskExecutor:
    """任务执行器"""
    
    def __init__(self, max_workers: int = 4):
        self.max_workers = max_workers
        self.task_handlers: Dict[str, Callable] = {}
        self._register_default_handlers()
    
    def _register_default_handlers(self):
        """注册默认任务处理器"""
        self.task_handlers['clean'] = self._clean_handler
        self.task_handlers['transform'] = self._transform_handler
        self.task_handlers['aggregate'] = self._aggregate_handler
        self.task_handlers['export'] = self._export_handler
    
    def register_handler(self, task_type: str, handler: Callable):
        """注册自定义任务处理器"""
        self.task_handlers[task_type] = handler
    
    def execute_task(self, task: TaskConfig, context: Dict[str, Any] = None) -> TaskResult:
        """执行单个任务"""
        context = context if context is not None else {}
        result = TaskResult(
            task_name=task.name,
            status=TaskStatus.PENDING
        )
        
        if not task.enabled:
            result.status = TaskStatus.SKIPPED
            logger.info(f"任务 {task.name} 已跳过")
            return result
        
        result.start_time = datetime.now()
        result.status = TaskStatus.RUNNING
        
        last_error = None
        for attempt in range(1, task.retry_count + 1):
            result.attempt = attempt
            try:
                logger.info(f"开始执行任务: {task.name} (尝试 {attempt}/{task.retry_count})")
                output = self._execute_task_internal(task, context)
                result.status = TaskStatus.SUCCESS
                result.output = output
                logger.info(f"任务 {task.name} 执行成功 (尝试 {attempt}/{task.retry_count})")
                break
            except Exception as e:
                last_error = e
                result.error_message = str(e)
                logger.error(f"任务 {task.name} 执行失败 (尝试 {attempt}/{task.retry_count}): {str(e)}")
                if attempt < task.retry_count:
                    logger.info(f"{task.retry_delay} 秒后重试...")
                    time.sleep(task.retry_delay)
        
        if result.status != TaskStatus.SUCCESS and last_error:
            result.status = TaskStatus.FAILED
        
        result.end_time = datetime.now()
        if result.start_time and result.end_time:
            result.duration = (result.end_time - result.start_time).total_seconds()
        
        return result
    
    def _execute_task_internal(self, task: TaskConfig, context: Dict[str, Any]) -> Dict[str, Any]:
        """内部执行任务"""
        handler = self.task_handlers.get(task.type.value)
        if not handler:
            raise TaskError(f"未找到任务类型 {task.type} 的处理器")
        
        return handler(task, context)
    
    def _clean_handler(self, task: TaskConfig, context: Dict[str, Any]) -> Dict[str, Any]:
        """数据清洗处理器"""
        logger.info(f"执行清洗任务: {task.name}")
        params = task.parameters
        
        processor = DataProcessor()
        input_file = params.get('input_file')
        
        if not input_file:
            raise TaskError("清洗任务需要指定 input_file 参数")
        
        _, ext = os.path.splitext(input_file.lower())
        if ext == '.csv':
            load_result = processor.load_csv(input_file, params.get('encoding', 'utf-8'))
        elif ext == '.json':
            load_result = processor.load_json(input_file, params.get('encoding', 'utf-8'))
        else:
            raise TaskError(f"不支持的文件格式: {ext}")
        
        result = {
            'input_file': input_file,
            'records_loaded': load_result.get('records_loaded', 0),
            'removed_duplicates': 0,
            'dropped_null_rows': 0,
            'filtered_rows': 0
        }
        
        if params.get('remove_duplicates', False):
            dup_cols = params.get('duplicate_columns')
            dup_result = processor.remove_duplicates(dup_cols)
            result['removed_duplicates'] = dup_result.get('removed_duplicates', 0)
        
        drop_null = params.get('drop_null_columns', False)
        if drop_null:
            null_cols = drop_null if isinstance(drop_null, list) else None
            null_result = processor.drop_null_columns(null_cols)
            result['dropped_null_rows'] = null_result.get('dropped_records', 0)
        
        filter_condition = params.get('filter')
        if filter_condition:
            filter_result = processor.filter_rows(filter_condition)
            result['filtered_rows'] = filter_result.get('filtered_records', 0)
        
        min_records = params.get('min_records', 0)
        if len(processor.data) < min_records:
            raise TaskError(f"清洗后记录数不足: {len(processor.data)} < {min_records}")
        
        output_file = params.get('output_file')
        if output_file:
            _, out_ext = os.path.splitext(output_file.lower())
            if out_ext == '.csv':
                processor.save_csv(output_file)
            elif out_ext == '.json':
                processor.save_json(output_file)
            result['output_file'] = output_file
        
        context[f"{task.name}_data"] = processor.data
        result['final_records'] = len(processor.data)
        result['columns'] = load_result.get('columns', [])
        
        return result
    
    def _transform_handler(self, task: TaskConfig, context: Dict[str, Any]) -> Dict[str, Any]:
        """数据转换处理器"""
        logger.info(f"执行转换任务: {task.name}")
        params = task.parameters
        
        processor = DataProcessor()
        
        input_data = params.get('input_data')
        input_file = params.get('input_file')
        
        if input_data and input_data in context:
            processor.data = context[input_data]
        elif input_file:
            _, ext = os.path.splitext(input_file.lower())
            if ext == '.csv':
                processor.load_csv(input_file)
            elif ext == '.json':
                processor.load_json(input_file)
        elif task.dependencies:
            for dep in reversed(task.dependencies):
                dep_data_key = f"{dep}_data"
                if dep_data_key in context:
                    processor.data = context[dep_data_key]
                    break
        
        if not processor.data:
            raise TaskError("未找到输入数据，请指定 input_file、input_data 或确保依赖任务已执行")
        
        result = {
            'initial_records': len(processor.data),
            'transformations_applied': 0,
            'columns_added': 0,
            'columns_transformed': 0
        }
        
        mappings = params.get('mappings', [])
        for mapping in mappings:
            if isinstance(mapping, dict):
                source = mapping.get('source')
                target = mapping.get('target')
                transform = mapping.get('transform')
                if source and target and transform:
                    trans_result = processor.transform_column(source, target, transform)
                    result['columns_transformed'] += trans_result.get('transformed_records', 0) > 0
                    result['transformations_applied'] += 1
        
        add_columns = params.get('add_columns', [])
        for col_config in add_columns:
            if isinstance(col_config, dict):
                name = col_config.get('name')
                value = col_config.get('value')
                if name and value:
                    add_result = processor.add_column(name, value)
                    result['columns_added'] += 1
        
        filter_condition = params.get('filter')
        if filter_condition:
            filter_result = processor.filter_rows(filter_condition)
            result['filtered_rows'] = filter_result.get('filtered_records', 0)
        
        output_file = params.get('output_file')
        if output_file:
            _, out_ext = os.path.splitext(output_file.lower())
            if out_ext == '.csv':
                processor.save_csv(output_file)
            elif out_ext == '.json':
                processor.save_json(output_file)
            result['output_file'] = output_file
        
        context[f"{task.name}_data"] = processor.data
        result['final_records'] = len(processor.data)
        result['sample_data'] = processor.get_sample(3)
        
        return result
    
    def _aggregate_handler(self, task: TaskConfig, context: Dict[str, Any]) -> Dict[str, Any]:
        """数据聚合处理器"""
        logger.info(f"执行聚合任务: {task.name}")
        params = task.parameters
        
        processor = DataProcessor()
        
        input_data = params.get('input_data')
        input_file = params.get('input_file')
        
        if input_data and input_data in context:
            processor.data = context[input_data]
        elif input_file:
            _, ext = os.path.splitext(input_file.lower())
            if ext == '.csv':
                processor.load_csv(input_file)
            elif ext == '.json':
                processor.load_json(input_file)
        elif task.dependencies:
            for dep in reversed(task.dependencies):
                dep_data_key = f"{dep}_data"
                if dep_data_key in context:
                    processor.data = context[dep_data_key]
                    break
        
        if not processor.data:
            raise TaskError("未找到输入数据，请指定 input_file、input_data 或确保依赖任务已执行")
        
        result = {
            'initial_records': len(processor.data),
            'aggregated_groups': 0,
            'aggregations_performed': 0
        }
        
        group_by = params.get('group_by', [])
        aggregations = params.get('aggregations', [])
        
        if group_by and aggregations:
            agg_result = processor.aggregate(group_by, aggregations)
            result.update(agg_result)
        
        sort_by = params.get('sort_by', [])
        sort_order = params.get('sort_order', [])
        if sort_by:
            sort_result = processor.sort(sort_by, sort_order)
            result['sorted'] = True
        
        output_file = params.get('output_file')
        if output_file:
            _, out_ext = os.path.splitext(output_file.lower())
            if out_ext == '.csv':
                processor.save_csv(output_file)
            elif out_ext == '.json':
                processor.save_json(output_file)
            result['output_file'] = output_file
        
        context[f"{task.name}_data"] = processor.data
        result['final_records'] = len(processor.data)
        result['sample_data'] = processor.get_sample(5)
        
        return result
    
    def _export_handler(self, task: TaskConfig, context: Dict[str, Any]) -> Dict[str, Any]:
        """数据导出处理器"""
        logger.info(f"执行导出任务: {task.name}")
        params = task.parameters
        
        processor = DataProcessor()
        
        input_data = params.get('input_data')
        input_file = params.get('input_file')
        
        if input_data and input_data in context:
            processor.data = context[input_data]
        elif input_file:
            _, ext = os.path.splitext(input_file.lower())
            if ext == '.csv':
                processor.load_csv(input_file)
            elif ext == '.json':
                processor.load_json(input_file)
        elif task.dependencies:
            for dep in reversed(task.dependencies):
                dep_data_key = f"{dep}_data"
                if dep_data_key in context:
                    processor.data = context[dep_data_key]
                    break
        
        if not processor.data:
            raise TaskError("未找到输入数据，请指定 input_file、input_data 或确保依赖任务已执行")
        
        output_file = params.get('output_file')
        output_format = params.get('format', 'csv')
        output_path = params.get('output_path', './output')
        base_filename = params.get('filename', task.name)
        formats = params.get('formats', ['csv'])
        partition_by = params.get('partition_by', [])
        
        result = {
            'records_exported': len(processor.data),
            'output_path': output_path,
            'formats': formats,
            'files': []
        }
        
        if output_file:
            output_dir = os.path.dirname(output_file)
            if output_dir:
                os.makedirs(output_dir, exist_ok=True)
            
            _, ext = os.path.splitext(output_file.lower())
            fmt = ext[1:] if ext else output_format
            
            if fmt in ['csv', 'json']:
                if fmt == 'csv':
                    processor.save_csv(output_file)
                elif fmt == 'json':
                    processor.save_json(output_file)
                result['files'].append(output_file)
        else:
            os.makedirs(output_path, exist_ok=True)
            
            if partition_by:
                partition_data = defaultdict(list)
                for row in processor.data:
                    key_parts = [str(row.get(col, 'unknown')) for col in partition_by]
                    key = '/'.join(f"{partition_by[i]}={key_parts[i]}" for i in range(len(key_parts)))
                    partition_data[key].append(row)
                
                for partition, rows in partition_data.items():
                    part_processor = DataProcessor()
                    part_processor.data = rows
                    partition_path = os.path.join(output_path, partition)
                    os.makedirs(partition_path, exist_ok=True)
                    
                    for fmt in formats:
                        filename = f"{base_filename}.{fmt}"
                        filepath = os.path.join(partition_path, filename)
                        
                        if fmt == 'csv':
                            part_processor.save_csv(filepath)
                        elif fmt == 'json':
                            part_processor.save_json(filepath)
                        result['files'].append(filepath)
            else:
                for fmt in formats:
                    filename = f"{base_filename}.{fmt}"
                    filepath = os.path.join(output_path, filename)
                    
                    if fmt == 'csv':
                        processor.save_csv(filepath)
                    elif fmt == 'json':
                        processor.save_json(filepath)
                    result['files'].append(filepath)
        
        result['files_written'] = len(result['files'])
        return result

class PipelineExecutor:
    """流水线执行器"""
    
    def __init__(self, task_executor: TaskExecutor = None):
        self.task_executor = task_executor or TaskExecutor()
        self.context: Dict[str, Any] = {}
    
    def execute_pipeline(self, config: PipelineConfig, 
                        failed_tasks: Optional[List[str]] = None,
                        retry_failed: bool = False) -> PipelineResult:
        """执行流水线"""
        result = PipelineResult(
            pipeline_name=config.name,
            status=TaskStatus.RUNNING,
            start_time=datetime.now()
        )
        
        logger.info(f"开始执行流水线: {config.name} v{config.version}")
        
        try:
            task_results = self._execute_tasks(config.tasks, failed_tasks, retry_failed)
            result.task_results = {tr.task_name: tr for tr in task_results}
            result.status = self._get_pipeline_status(task_results)
            result.summary = self._generate_summary(task_results)
            
        except Exception as e:
            result.status = TaskStatus.FAILED
            logger.error(f"流水线执行失败: {str(e)}", exc_info=True)
        
        finally:
            result.end_time = datetime.now()
            result.duration = (result.end_time - result.start_time).total_seconds()
        
        return result
    
    def _execute_tasks(self, tasks: List[TaskConfig], failed_tasks: List[str] = None,
                      retry_failed: bool = False) -> List[TaskResult]:
        """执行所有任务，处理依赖关系"""
        task_map = {task.name: task for task in tasks}
        task_results: Dict[str, TaskResult] = {}
        completed_tasks: set = set()
        
        if failed_tasks and retry_failed:
            for task in tasks:
                if task.name not in failed_tasks:
                    completed_tasks.add(task.name)
                    task_results[task.name] = TaskResult(
                        task_name=task.name,
                        status=TaskStatus.SUCCESS,
                        error_message="之前已成功执行"
                    )
        
        while len(completed_tasks) < len(tasks):
            runnable_tasks = self._get_runnable_tasks(tasks, completed_tasks, task_results)
            
            if not runnable_tasks:
                remaining = set(task_map.keys()) - completed_tasks
                if remaining:
                    raise DependencyError(f"无法执行剩余任务，存在未满足的依赖: {remaining}")
                break
            
            for task in runnable_tasks:
                if task.name in task_results and task_results[task.name].status != TaskStatus.PENDING:
                    continue
                    
                task_result = self.task_executor.execute_task(task, self.context)
                task_results[task.name] = task_result
                
                if task_result.status in [TaskStatus.SUCCESS, TaskStatus.FAILED]:
                    completed_tasks.add(task.name)
        
        return list(task_results.values())
    
    def _get_runnable_tasks(self, tasks: List[TaskConfig], 
                          completed: set, results: Dict[str, TaskResult]) -> List[TaskConfig]:
        """获取可执行的任务"""
        runnable = []
        for task in tasks:
            if task.name in completed:
                continue
            
            if task.name in results and results[task.name].status in [TaskStatus.SUCCESS, TaskStatus.FAILED, TaskStatus.SKIPPED]:
                continue
            
            deps_succeeded = True
            deps_completed = True
            
            for dep in task.dependencies:
                if dep not in results:
                    deps_completed = False
                    deps_succeeded = False
                    break
                elif results[dep].status == TaskStatus.FAILED:
                    completed.add(task.name)
                    results[task.name] = TaskResult(
                        task_name=task.name,
                        status=TaskStatus.SKIPPED,
                        error_message=f"依赖任务 {dep} 失败"
                    )
                    deps_succeeded = False
                    break
                elif results[dep].status not in [TaskStatus.SUCCESS, TaskStatus.SKIPPED]:
                    deps_completed = False
                    deps_succeeded = False
                    break
            
            if deps_succeeded and task.name not in results:
                runnable.append(task)
        
        return runnable
    
    def _get_pipeline_status(self, task_results: List[TaskResult]) -> TaskStatus:
        """获取流水线状态"""
        if any(tr.status == TaskStatus.FAILED for tr in task_results):
            return TaskStatus.FAILED
        if all(tr.status in [TaskStatus.SUCCESS, TaskStatus.SKIPPED] for tr in task_results):
            return TaskStatus.SUCCESS
        return TaskStatus.RUNNING
    
    def _generate_summary(self, task_results: List[TaskResult]) -> Dict[str, Any]:
        """生成执行摘要"""
        summary = {
            "total_tasks": len(task_results),
            "successful": sum(1 for tr in task_results if tr.status == TaskStatus.SUCCESS),
            "failed": sum(1 for tr in task_results if tr.status == TaskStatus.FAILED),
            "skipped": sum(1 for tr in task_results if tr.status == TaskStatus.SKIPPED),
            "task_details": [
                {
                    "name": tr.task_name,
                    "status": tr.status.value,
                    "duration": tr.duration,
                    "attempt": tr.attempt,
                    "error": tr.error_message if tr.error_message else None,
                    "output": tr.output
                }
                for tr in task_results
            ]
        }
        return summary
