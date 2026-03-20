"""
数据模型定义
"""

from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from typing import Any, Dict, List, Optional


class TaskStatus(Enum):
    """任务状态"""
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    RETRYING = "retrying"
    SKIPPED = "skipped"


class TaskType(Enum):
    """任务类型"""
    LOAD = "load"
    CLEAN = "clean"
    TRANSFORM = "transform"
    AGGREGATE = "aggregate"
    EXPORT = "export"
    CUSTOM = "custom"


@dataclass
class TaskConfig:
    """任务配置"""
    name: str
    type: TaskType
    description: str = ""
    depends_on: List[str] = field(default_factory=list)
    retry_count: int = 3
    retry_delay: int = 5
    timeout: int = 300
    params: Dict[str, Any] = field(default_factory=dict)
    enabled: bool = True


@dataclass
class TaskResult:
    """任务执行结果"""
    task_name: str
    status: TaskStatus
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    duration: float = 0.0
    message: str = ""
    output: Any = None
    error: Optional[str] = None
    retry_attempts: int = 0


@dataclass
class PipelineConfig:
    """流水线配置"""
    name: str
    version: str = "1.0"
    description: str = ""
    tasks: List[TaskConfig] = field(default_factory=list)
    global_params: Dict[str, Any] = field(default_factory=dict)
    log_level: str = "INFO"
    output_dir: str = "./output"


@dataclass
class PipelineResult:
    """流水线执行结果"""
    pipeline_name: str
    status: TaskStatus
    start_time: datetime = field(default_factory=datetime.now)
    end_time: Optional[datetime] = None
    duration: float = 0.0
    task_results: Dict[str, TaskResult] = field(default_factory=dict)
    summary: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "pipeline_name": self.pipeline_name,
            "status": self.status.value,
            "start_time": self.start_time.isoformat() if self.start_time else None,
            "end_time": self.end_time.isoformat() if self.end_time else None,
            "duration": self.duration,
            "task_results": {
                name: {
                    "status": r.status.value,
                    "duration": r.duration,
                    "message": r.message,
                    "error": r.error,
                    "retry_attempts": r.retry_attempts
                }
                for name, r in self.task_results.items()
            },
            "summary": self.summary
        }
