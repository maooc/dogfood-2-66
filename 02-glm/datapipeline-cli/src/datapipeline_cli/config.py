import yaml
import re
from pathlib import Path
from typing import Union, Dict, Any
from .models import PipelineConfig, TaskConfig, RetryConfig, TaskType


class ConfigLoader:
    VAR_PATTERN = re.compile(r'\$\{([^}]+)\}')
    
    @staticmethod
    def load(config_path: Union[str, Path]) -> PipelineConfig:
        config_path = Path(config_path)
        if not config_path.exists():
            raise FileNotFoundError(f"Configuration file not found: {config_path}")
        
        with open(config_path, "r", encoding="utf-8") as f:
            raw_config = yaml.safe_load(f)
        
        if not raw_config:
            raise ValueError(f"Empty configuration file: {config_path}")
        
        return ConfigLoader._parse_config(raw_config, config_path)
    
    @staticmethod
    def _resolve_variables(value: Any, variables: Dict[str, str]) -> Any:
        if isinstance(value, str):
            def replace_var(match):
                var_name = match.group(1)
                if var_name in variables:
                    return variables[var_name]
                return match.group(0)
            return ConfigLoader.VAR_PATTERN.sub(replace_var, value)
        elif isinstance(value, dict):
            return {k: ConfigLoader._resolve_variables(v, variables) for k, v in value.items()}
        elif isinstance(value, list):
            return [ConfigLoader._resolve_variables(item, variables) for item in value]
        return value
    
    @staticmethod
    def _parse_config(raw: dict, config_path: Path) -> PipelineConfig:
        variables = raw.get("variables", {})
        
        base_dir = config_path.parent.resolve()
        default_output = str(base_dir / "output")
        default_log = str(base_dir / "logs")
        default_result = str(base_dir / "results")
        
        global_retry = raw.get("global_retry", {})
        retry_config = RetryConfig(
            max_retries=global_retry.get("max_retries", 3),
            retry_delay=global_retry.get("retry_delay", 1.0),
            exponential_backoff=global_retry.get("exponential_backoff", True),
        )
        
        tasks = []
        for task_raw in raw.get("tasks", []):
            resolved_params = ConfigLoader._resolve_variables(
                task_raw.get("params", {}), variables
            )
            
            task_retry = task_raw.get("retry", {})
            task_retry_config = RetryConfig(
                max_retries=task_retry.get("max_retries", retry_config.max_retries),
                retry_delay=task_retry.get("retry_delay", retry_config.retry_delay),
                exponential_backoff=task_retry.get("exponential_backoff", retry_config.exponential_backoff),
            )
            
            task = TaskConfig(
                id=task_raw["id"],
                name=task_raw["name"],
                type=TaskType(task_raw["type"]),
                description=task_raw.get("description"),
                dependencies=task_raw.get("dependencies", []),
                retry=task_retry_config,
                params=resolved_params,
                enabled=task_raw.get("enabled", True),
            )
            tasks.append(task)
        
        return PipelineConfig(
            name=raw["name"],
            version=raw.get("version", "1.0.0"),
            description=raw.get("description"),
            tasks=tasks,
            global_retry=retry_config,
            output_dir=raw.get("output_dir", default_output),
            log_dir=raw.get("log_dir", default_log),
            result_dir=raw.get("result_dir", default_result),
            variables=variables,
        )
    
    @staticmethod
    def validate_config(config: PipelineConfig) -> list:
        errors = []
        
        task_ids = {task.id for task in config.tasks}
        
        for task in config.tasks:
            for dep in task.dependencies:
                if dep not in task_ids:
                    errors.append(f"Task '{task.id}' has unknown dependency: '{dep}'")
        
        visited = set()
        rec_stack = set()
        
        def has_cycle(task_id: str) -> bool:
            visited.add(task_id)
            rec_stack.add(task_id)
            
            task = next((t for t in config.tasks if t.id == task_id), None)
            if task:
                for dep in task.dependencies:
                    if dep not in visited:
                        if has_cycle(dep):
                            return True
                    elif dep in rec_stack:
                        return True
            
            rec_stack.remove(task_id)
            return False
        
        for task in config.tasks:
            if task.id not in visited:
                if has_cycle(task.id):
                    errors.append(f"Circular dependency detected involving task: '{task.id}'")
                    break
        
        duplicate_ids = []
        seen_ids = set()
        for task in config.tasks:
            if task.id in seen_ids:
                duplicate_ids.append(task.id)
            seen_ids.add(task.id)
        
        if duplicate_ids:
            errors.append(f"Duplicate task IDs found: {', '.join(set(duplicate_ids))}")
        
        return errors
