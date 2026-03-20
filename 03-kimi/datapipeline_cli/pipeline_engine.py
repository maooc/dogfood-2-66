"""
真实流水线执行引擎 - 支持数据传递和 Retry
"""

import json
import os
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

import pandas as pd

from .data_io import DataFrameIO
from .models import PipelineConfig, PipelineResult, TaskConfig, TaskResult, TaskStatus
from .task_handlers import TaskHandlerFactory


class PipelineEngine:
    """真实流水线执行引擎"""

    def __init__(self, config: PipelineConfig, log_dir: Optional[str] = None,
                 data_dir: Optional[str] = None, resume_from: Optional[str] = None):
        self.config = config
        self.log_dir = Path(log_dir) if log_dir else Path(config.output_dir) / "logs"
        self.log_dir.mkdir(parents=True, exist_ok=True)

        # 数据目录 - 用于保存中间结果
        self.data_dir = Path(data_dir) if data_dir else Path(config.output_dir) / "data"
        self.data_dir.mkdir(parents=True, exist_ok=True)

        # 任务执行状态
        self._task_results: Dict[str, TaskResult] = {}
        self._task_data: Dict[str, pd.DataFrame] = {}  # 每个任务的输出数据
        self._execution_order: List[str] = []

        # 先设置 logger
        self._logger = self._setup_logger()

        # 恢复模式 - 从上次结果恢复（在 logger 之后）
        self.resume_from = resume_from
        self._previous_result: Optional[PipelineResult] = None
        if resume_from:
            self._load_previous_result(resume_from)

    def _load_previous_result(self, result_path: str) -> None:
        """加载上次执行结果用于恢复"""
        try:
            with open(result_path, 'r', encoding='utf-8') as f:
                data = json.load(f)

            # 恢复已成功的任务结果
            for task_name, task_data in data.get('task_results', {}).items():
                if task_data.get('status') == 'success':
                    # 尝试加载对应的数据文件
                    data_file = self.data_dir / f"{task_name}.parquet"
                    if data_file.exists():
                        self._logger.info(f"恢复任务数据: {task_name}")
                        self._task_data[task_name] = pd.read_parquet(data_file)

            self._logger.info(f"已加载上次执行结果: {result_path}")
        except Exception as e:
            self._logger.warning(f"无法加载上次结果: {e}")

    def _setup_logger(self):
        """设置日志记录器"""
        import logging

        logger = logging.getLogger(f"pipeline.{self.config.name}")
        logger.setLevel(getattr(logging, self.config.log_level.upper(), logging.INFO))

        # 清除已有处理器
        logger.handlers.clear()

        # 文件日志
        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        log_file = self.log_dir / f"{self.config.name}_{timestamp}.log"
        file_handler = logging.FileHandler(log_file, encoding='utf-8')
        file_handler.setFormatter(logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        ))
        logger.addHandler(file_handler)

        # 控制台日志
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(logging.Formatter(
            '%(levelname)s: %(message)s'
        ))
        logger.addHandler(console_handler)

        return logger

    def _build_dependency_graph(self) -> Dict[str, Set[str]]:
        """构建依赖图"""
        graph = defaultdict(set)
        for task in self.config.tasks:
            if task.enabled:
                graph[task.name] = set(task.depends_on)
        return graph

    def _topological_sort(self) -> List[str]:
        """拓扑排序获取执行顺序"""
        graph = self._build_dependency_graph()
        in_degree = {task: 0 for task in graph}

        for task, deps in graph.items():
            for dep in deps:
                if dep in in_degree:
                    in_degree[task] += 1

        queue = [task for task, degree in in_degree.items() if degree == 0]
        result = []

        while queue:
            task = queue.pop(0)
            result.append(task)

            for other_task, deps in graph.items():
                if task in deps:
                    in_degree[other_task] -= 1
                    if in_degree[other_task] == 0:
                        queue.append(other_task)

        return result

    def _get_task_by_name(self, name: str) -> Optional[TaskConfig]:
        """根据名称获取任务配置"""
        for task in self.config.tasks:
            if task.name == name:
                return task
        return None

    def _get_task_input_data(self, task: TaskConfig) -> Optional[pd.DataFrame]:
        """获取任务的输入数据"""
        # 如果有依赖，使用最后一个依赖任务的输出
        if task.depends_on:
            last_dep = task.depends_on[-1]
            if last_dep in self._task_data:
                return self._task_data[last_dep].copy()

        # 检查是否是 load 类型任务
        if task.type.value == 'load':
            return None  # load 任务自己读取数据

        # 尝试从之前的结果恢复
        if task.name in self._task_data:
            return self._task_data[task.name].copy()

        return None

    def _save_task_data(self, task_name: str, df: pd.DataFrame) -> None:
        """保存任务输出数据"""
        output_file = self.data_dir / f"{task_name}.parquet"
        df.to_parquet(output_file, index=False)
        self._logger.debug(f"任务数据已保存: {output_file}")

    def _execute_task(self, task: TaskConfig, context: Dict[str, Any]) -> TaskResult:
        """执行单个任务（带重试）"""
        self._logger.info(f"开始执行任务: {task.name} (类型: {task.type.value})")

        start_time = datetime.now()

        # 检查是否需要跳过（恢复模式下已成功的任务）
        if self.resume_from and task.name in self._task_data:
            self._logger.info(f"跳过已成功的任务: {task.name}")
            return TaskResult(
                task_name=task.name,
                status=TaskStatus.SUCCESS,
                start_time=start_time,
                end_time=datetime.now(),
                message="从上次结果恢复",
                output={"restored": True, "rows": len(self._task_data[task.name])}
            )

        # 获取输入数据
        input_df = self._get_task_input_data(task)

        for attempt in range(task.retry_count + 1):
            try:
                if attempt > 0:
                    self._logger.info(f"任务 {task.name} 第 {attempt} 次重试...")
                    time.sleep(task.retry_delay)

                handler = TaskHandlerFactory.get_handler(task)
                result = handler.execute(input_df, context)

                result.start_time = start_time
                result.end_time = datetime.now()
                result.duration = (result.end_time - start_time).total_seconds()
                result.retry_attempts = attempt

                if result.status == TaskStatus.SUCCESS:
                    # 保存任务输出数据
                    if hasattr(handler, '_df') and handler._df is not None:
                        self._task_data[task.name] = handler._df
                        self._save_task_data(task.name, handler._df)

                    self._logger.info(f"任务 {task.name} 执行成功")
                    return result
                else:
                    raise Exception(result.error or "任务执行失败")

            except Exception as e:
                error_msg = str(e)
                self._logger.error(f"任务 {task.name} 执行失败 (尝试 {attempt + 1}/{task.retry_count + 1}): {error_msg}")

                if attempt == task.retry_count:
                    return TaskResult(
                        task_name=task.name,
                        status=TaskStatus.FAILED,
                        start_time=start_time,
                        end_time=datetime.now(),
                        duration=(datetime.now() - start_time).total_seconds(),
                        message=f"任务失败，已重试 {task.retry_count} 次",
                        error=error_msg,
                        retry_attempts=attempt
                    )

    def _can_execute(self, task_name: str) -> bool:
        """检查任务是否可以执行（依赖是否完成）"""
        task = self._get_task_by_name(task_name)
        if not task:
            return False

        for dep in task.depends_on:
            if dep not in self._task_results:
                return False
            if self._task_results[dep].status != TaskStatus.SUCCESS:
                return False
        return True

    def run(self, task_filter: Optional[List[str]] = None) -> PipelineResult:
        """运行流水线"""
        start_time = datetime.now()
        self._logger.info(f"开始执行流水线: {self.config.name}")

        pipeline_result = PipelineResult(
            pipeline_name=self.config.name,
            status=TaskStatus.RUNNING,
            start_time=start_time
        )

        execution_order = self._topological_sort()

        if task_filter:
            execution_order = [t for t in execution_order if t in task_filter]

        context = self.config.global_params.copy()
        failed_tasks = []

        for task_name in execution_order:
            task = self._get_task_by_name(task_name)
            if not task or not task.enabled:
                continue

            if not self._can_execute(task_name):
                self._logger.warning(f"跳过任务 {task_name}: 依赖未满足")
                result = TaskResult(
                    task_name=task_name,
                    status=TaskStatus.SKIPPED,
                    message="依赖未满足"
                )
                self._task_results[task_name] = result
                pipeline_result.task_results[task_name] = result
                continue

            result = self._execute_task(task, context)
            self._task_results[task_name] = result
            pipeline_result.task_results[task_name] = result

            if result.status == TaskStatus.SUCCESS:
                context[f"{task_name}_output"] = result.output
            else:
                failed_tasks.append(task_name)
                if not task.params.get('continue_on_error', False):
                    self._logger.error(f"流水线中止: 任务 {task_name} 失败")
                    break

        end_time = datetime.now()
        pipeline_result.end_time = end_time
        pipeline_result.duration = (end_time - start_time).total_seconds()

        if failed_tasks:
            pipeline_result.status = TaskStatus.FAILED
        else:
            pipeline_result.status = TaskStatus.SUCCESS

        pipeline_result.summary = self._generate_summary()
        self._save_result(pipeline_result)

        self._logger.info(f"流水线执行完成: {pipeline_result.status.value}")
        return pipeline_result

    def _generate_summary(self) -> Dict[str, Any]:
        """生成执行摘要"""
        total = len(self._task_results)
        success = sum(1 for r in self._task_results.values() if r.status == TaskStatus.SUCCESS)
        failed = sum(1 for r in self._task_results.values() if r.status == TaskStatus.FAILED)
        skipped = sum(1 for r in self._task_results.values() if r.status == TaskStatus.SKIPPED)

        # 统计数据处理量
        total_rows_processed = 0
        for task_name, df in self._task_data.items():
            total_rows_processed += len(df)

        return {
            "total_tasks": total,
            "success": success,
            "failed": failed,
            "skipped": skipped,
            "success_rate": f"{success/total*100:.1f}%" if total > 0 else "0%",
            "total_rows_processed": total_rows_processed,
            "data_files_saved": len(self._task_data)
        }

    def _save_result(self, result: PipelineResult) -> None:
        """保存执行结果"""
        timestamp = result.start_time.strftime('%Y%m%d_%H%M%S')
        result_file = self.log_dir / f"{self.config.name}_{timestamp}_result.json"

        with open(result_file, 'w', encoding='utf-8') as f:
            json.dump(result.to_dict(), f, ensure_ascii=False, indent=2)

        self._logger.info(f"执行结果已保存: {result_file}")

        # 同时保存最新结果的软链接/副本
        latest_file = self.log_dir / f"{self.config.name}_latest_result.json"
        with open(latest_file, 'w', encoding='utf-8') as f:
            json.dump(result.to_dict(), f, ensure_ascii=False, indent=2)

    def list_tasks(self) -> List[Dict[str, Any]]:
        """列出所有任务"""
        tasks = []
        for task in self.config.tasks:
            tasks.append({
                "name": task.name,
                "type": task.type.value,
                "description": task.description,
                "depends_on": task.depends_on,
                "enabled": task.enabled,
                "retry_count": task.retry_count
            })
        return tasks

    def get_task_status(self, task_name: str) -> Optional[TaskResult]:
        """获取任务状态"""
        return self._task_results.get(task_name)

    def get_task_data(self, task_name: str) -> Optional[pd.DataFrame]:
        """获取任务输出数据"""
        return self._task_data.get(task_name)
