"""
YAML 配置解析和验证
"""

import os
from pathlib import Path
from typing import Any, Dict, List, Optional

import yaml

from .models import PipelineConfig, TaskConfig, TaskType


class ConfigValidationError(Exception):
    """配置验证错误"""
    pass


class ConfigParser:
    """配置解析器"""

    VALID_TASK_TYPES = {t.value for t in TaskType}

    def __init__(self, config_path: str):
        self.config_path = Path(config_path)
        self._raw_config: Optional[Dict[str, Any]] = None

    def parse(self) -> PipelineConfig:
        """解析配置文件"""
        if not self.config_path.exists():
            raise ConfigValidationError(f"配置文件不存在: {self.config_path}")

        with open(self.config_path, 'r', encoding='utf-8') as f:
            self._raw_config = yaml.safe_load(f)

        if not self._raw_config:
            raise ConfigValidationError("配置文件为空")

        self._validate_structure()

        pipeline = PipelineConfig(
            name=self._raw_config.get('name', 'unnamed_pipeline'),
            version=self._raw_config.get('version', '1.0'),
            description=self._raw_config.get('description', ''),
            global_params=self._raw_config.get('global_params', {}),
            log_level=self._raw_config.get('log_level', 'INFO'),
            output_dir=self._raw_config.get('output_dir', './output')
        )

        tasks_config = self._raw_config.get('tasks', [])
        pipeline.tasks = self._parse_tasks(tasks_config)

        self._validate_dependencies(pipeline)

        return pipeline

    def _validate_structure(self) -> None:
        """验证配置结构"""
        if not isinstance(self._raw_config, dict):
            raise ConfigValidationError("配置根必须是字典类型")

        if 'tasks' not in self._raw_config:
            raise ConfigValidationError("缺少必需的 'tasks' 字段")

        if not isinstance(self._raw_config['tasks'], list):
            raise ConfigValidationError("'tasks' 必须是列表类型")

    def _parse_tasks(self, tasks_config: List[Dict[str, Any]]) -> List[TaskConfig]:
        """解析任务配置"""
        tasks = []
        task_names = set()

        for idx, task_data in enumerate(tasks_config):
            if not isinstance(task_data, dict):
                raise ConfigValidationError(f"第 {idx + 1} 个任务必须是字典类型")

            task = self._parse_single_task(task_data, idx + 1)

            if task.name in task_names:
                raise ConfigValidationError(f"任务名称重复: {task.name}")

            task_names.add(task.name)
            tasks.append(task)

        return tasks

    def _parse_single_task(self, task_data: Dict[str, Any], index: int) -> TaskConfig:
        """解析单个任务"""
        if 'name' not in task_data:
            raise ConfigValidationError(f"第 {index} 个任务缺少 'name' 字段")

        if 'type' not in task_data:
            raise ConfigValidationError(f"任务 '{task_data['name']}' 缺少 'type' 字段")

        task_type = task_data['type']
        if task_type not in self.VALID_TASK_TYPES:
            raise ConfigValidationError(
                f"任务 '{task_data['name']}' 的类型 '{task_type}' 无效，"
                f"有效类型: {', '.join(self.VALID_TASK_TYPES)}"
            )

        return TaskConfig(
            name=task_data['name'],
            type=TaskType(task_type),
            description=task_data.get('description', ''),
            depends_on=task_data.get('depends_on', []),
            retry_count=task_data.get('retry_count', 3),
            retry_delay=task_data.get('retry_delay', 5),
            timeout=task_data.get('timeout', 300),
            params=task_data.get('params', {}),
            enabled=task_data.get('enabled', True)
        )

    def _validate_dependencies(self, pipeline: PipelineConfig) -> None:
        """验证任务依赖关系"""
        task_names = {task.name for task in pipeline.tasks}

        for task in pipeline.tasks:
            for dep in task.depends_on:
                if dep not in task_names:
                    raise ConfigValidationError(
                        f"任务 '{task.name}' 依赖的任务 '{dep}' 不存在"
                    )

        self._check_circular_dependencies(pipeline)

    def _check_circular_dependencies(self, pipeline: PipelineConfig) -> None:
        """检查循环依赖"""
        graph = {task.name: set(task.depends_on) for task in pipeline.tasks}

        visited = set()
        rec_stack = set()

        def has_cycle(node: str, path: List[str]) -> Optional[List[str]]:
            visited.add(node)
            rec_stack.add(node)

            for neighbor in graph.get(node, set()):
                if neighbor not in visited:
                    cycle = has_cycle(neighbor, path + [neighbor])
                    if cycle:
                        return cycle
                elif neighbor in rec_stack:
                    cycle_start = path.index(neighbor) if neighbor in path else len(path)
                    return path[cycle_start:] + [neighbor]

            rec_stack.remove(node)
            return None

        for task in pipeline.tasks:
            if task.name not in visited:
                cycle = has_cycle(task.name, [task.name])
                if cycle:
                    raise ConfigValidationError(f"检测到循环依赖: {' -> '.join(cycle)}")

    def validate_only(self) -> List[str]:
        """仅验证配置，返回错误列表"""
        errors = []

        try:
            self.parse()
        except ConfigValidationError as e:
            errors.append(str(e))
        except yaml.YAMLError as e:
            errors.append(f"YAML 解析错误: {e}")
        except Exception as e:
            errors.append(f"未知错误: {e}")

        return errors


def load_config(config_path: str) -> PipelineConfig:
    """加载配置文件的便捷函数"""
    parser = ConfigParser(config_path)
    return parser.parse()
