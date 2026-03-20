"""数据模型模块"""

from dataclasses import dataclass, field
from enum import Enum
from typing import List, Dict, Any, Optional
from datetime import datetime

class TaskStatus(str, Enum):
    """任务状态枚举"""
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"

class TaskType(str, Enum):
    """任务类型枚举"""
    CLEAN = "clean"
    TRANSFORM = "transform"
    AGGREGATE = "aggregate"
    EXPORT = "export"

@dataclass
class TaskConfig:
    """任务配置"""
    name: str
    type: TaskType
    description: str = ""
    dependencies: List[str] = field(default_factory=list)
    retry_count: int = 3
    retry_delay: int = 5
    timeout: int = 300
    parameters: Dict[str, Any] = field(default_factory=dict)
    enabled: bool = True

@dataclass
class PipelineConfig:
    """流水线配置"""
    name: str
    version: str
    description: str = ""
    tasks: List[TaskConfig] = field(default_factory=list)
    variables: Dict[str, Any] = field(default_factory=dict)

@dataclass
class TaskResult:
    """任务执行结果"""
    task_name: str
    status: TaskStatus
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    duration: float = 0.0
    attempt: int = 1
    error_message: str = ""
    output: Dict[str, Any] = field(default_factory=dict)

@dataclass
class PipelineResult:
    """流水线执行结果"""
    pipeline_name: str
    status: TaskStatus
    start_time: datetime
    end_time: Optional[datetime] = None
    duration: float = 0.0
    task_results: Dict[str, TaskResult] = field(default_factory=dict)
    summary: Dict[str, Any] = field(default_factory=dict)
