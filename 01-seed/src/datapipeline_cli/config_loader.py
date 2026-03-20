"""配置加载模块"""

import os
import re
from typing import Dict, Any, List
import yaml
from dotenv import load_dotenv

from .exceptions import ConfigError, ValidationError
from .models import PipelineConfig, TaskConfig, TaskType

class ConfigLoader:
    """配置加载器"""
    
    VARIABLE_PATTERN = re.compile(r'\$\{([^}^{]+)\}')
    
    def __init__(self, config_dir: str = None):
        self.config_dir = config_dir or os.getcwd()
        load_dotenv()
    
    def load_pipeline_config(self, config_path: str) -> PipelineConfig:
        """加载流水线配置"""
        if not os.path.exists(config_path):
            raise ConfigError(f"配置文件不存在: {config_path}")
        
        try:
            with open(config_path, 'r', encoding='utf-8') as f:
                config_data = yaml.safe_load(f)
        except yaml.YAMLError as e:
            raise ConfigError(f"YAML 解析错误: {str(e)}")
        
        variables = self._load_variables(config_data.get('variables', {}))
        config_data = self._substitute_variables(config_data, variables)
        
        return self._parse_pipeline_config(config_data)
    
    def _load_variables(self, variables_config: Dict[str, Any]) -> Dict[str, Any]:
        """加载变量，支持从环境变量读取"""
        variables = {}
        for key, value in variables_config.items():
            if isinstance(value, str):
                match = self.VARIABLE_PATTERN.match(value)
                if match:
                    env_var = match.group(1)
                    variables[key] = os.getenv(env_var, value)
                    continue
            variables[key] = value
        return variables
    
    def _substitute_variables(self, data: Any, variables: Dict[str, Any]) -> Any:
        """递归替换配置中的变量"""
        if isinstance(data, str):
            def replace_var(match):
                var_name = match.group(1)
                return str(variables.get(var_name, match.group(0)))
            return self.VARIABLE_PATTERN.sub(replace_var, data)
        
        elif isinstance(data, dict):
            return {
                key: self._substitute_variables(value, variables)
                for key, value in data.items()
            }
        
        elif isinstance(data, list):
            return [self._substitute_variables(item, variables) for item in data]
        
        else:
            return data
    
    def _parse_pipeline_config(self, data: Dict[str, Any]) -> PipelineConfig:
        """解析流水线配置"""
        required_fields = ['name', 'version', 'tasks']
        for field in required_fields:
            if field not in data:
                raise ConfigError(f"缺少必填字段: {field}")
        
        tasks = []
        for task_data in data.get('tasks', []):
            tasks.append(self._parse_task_config(task_data))
        
        return PipelineConfig(
            name=data['name'],
            version=data['version'],
            description=data.get('description', ''),
            tasks=tasks,
            variables=data.get('variables', {})
        )
    
    def _parse_task_config(self, data: Dict[str, Any]) -> TaskConfig:
        """解析任务配置"""
        required_fields = ['name', 'type']
        for field in required_fields:
            if field not in data:
                raise ConfigError(f"任务缺少必填字段: {field}")
        
        try:
            task_type = TaskType(data['type'])
        except ValueError:
            raise ConfigError(f"无效的任务类型: {data['type']}. 可用类型: {[t.value for t in TaskType]}")
        
        return TaskConfig(
            name=data['name'],
            type=task_type,
            description=data.get('description', ''),
            dependencies=data.get('dependencies', []),
            retry_count=data.get('retry_count', 3),
            retry_delay=data.get('retry_delay', 5),
            timeout=data.get('timeout', 300),
            parameters=data.get('parameters', {}),
            enabled=data.get('enabled', True)
        )
    
    def validate_pipeline_config(self, config: PipelineConfig) -> bool:
        """验证流水线配置"""
        errors = []
        
        task_names = {task.name for task in config.tasks}
        for task in config.tasks:
            for dep in task.dependencies:
                if dep not in task_names:
                    errors.append(f"任务 '{task.name}' 依赖不存在的任务: '{dep}'")
        
        if self._has_circular_dependency(config.tasks):
            errors.append("存在循环依赖")
        
        for i, task in enumerate(config.tasks):
            if not task.name.strip():
                errors.append(f"第 {i+1} 个任务名称不能为空")
        
        if errors:
            raise ValidationError("配置验证失败:\n- " + "\n- ".join(errors))
        
        return True
    
    def _has_circular_dependency(self, tasks: List[TaskConfig]) -> bool:
        """检查循环依赖"""
        task_map = {task.name: set(task.dependencies) for task in tasks}
        visited = set()
        recursion_stack = set()
        
        def dfs(task_name):
            visited.add(task_name)
            recursion_stack.add(task_name)
            
            for dep in task_map.get(task_name, []):
                if dep not in visited:
                    if dfs(dep):
                        return True
                elif dep in recursion_stack:
                    return True
            
            recursion_stack.remove(task_name)
            return False
        
        for task_name in task_map:
            if task_name not in visited:
                if dfs(task_name):
                    return True
        
        return False
