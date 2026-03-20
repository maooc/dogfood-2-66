from enum import Enum
from typing import Any, Dict, List, Optional
from datetime import datetime
from pydantic import BaseModel, Field, field_serializer


class TaskStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"


class TaskType(str, Enum):
    CLEAN = "clean"
    TRANSFORM = "transform"
    AGGREGATE = "aggregate"
    EXPORT = "export"


class RetryConfig(BaseModel):
    max_retries: int = Field(default=3, ge=0)
    retry_delay: float = Field(default=1.0, ge=0)
    exponential_backoff: bool = Field(default=True)


class TaskConfig(BaseModel):
    id: str
    name: str
    type: TaskType
    description: Optional[str] = None
    dependencies: List[str] = Field(default_factory=list)
    retry: RetryConfig = Field(default_factory=RetryConfig)
    params: Dict[str, Any] = Field(default_factory=dict)
    enabled: bool = True


class VariableConfig(BaseModel):
    name: str
    value: str
    description: Optional[str] = None


class PipelineConfig(BaseModel):
    name: str
    version: str = "1.0.0"
    description: Optional[str] = None
    tasks: List[TaskConfig]
    global_retry: RetryConfig = Field(default_factory=RetryConfig)
    output_dir: str = "./output"
    log_dir: str = "./logs"
    result_dir: str = "./results"
    variables: Dict[str, str] = Field(default_factory=dict)


class TaskResult(BaseModel):
    task_id: str
    status: TaskStatus
    start_time: Optional[datetime] = None
    end_time: Optional[datetime] = None
    duration_seconds: Optional[float] = None
    retries: int = 0
    error_message: Optional[str] = None
    output: Optional[Dict[str, Any]] = None
    output_file: Optional[str] = None

    @field_serializer('start_time', 'end_time')
    def serialize_datetime(self, dt: Optional[datetime], _info) -> Optional[str]:
        if dt is None:
            return None
        return dt.isoformat()


class PipelineResult(BaseModel):
    pipeline_name: str
    config_file: Optional[str] = None
    run_id: Optional[str] = None
    start_time: datetime
    end_time: Optional[datetime] = None
    duration_seconds: Optional[float] = None
    total_tasks: int = 0
    successful_tasks: int = 0
    failed_tasks: int = 0
    skipped_tasks: int = 0
    task_results: Dict[str, TaskResult] = Field(default_factory=dict)
    success: bool = False
    resumed_from: Optional[str] = None

    @field_serializer('start_time', 'end_time')
    def serialize_datetime(self, dt: Optional[datetime], _info) -> Optional[str]:
        if dt is None:
            return None
        return dt.isoformat()

    def get_summary(self) -> str:
        lines = [
            f"Pipeline: {self.pipeline_name}",
            f"Run ID: {self.run_id or 'N/A'}",
            f"Status: {'SUCCESS' if self.success else 'FAILED'}",
            f"Duration: {self.duration_seconds:.2f}s" if self.duration_seconds else "Duration: N/A",
            f"Tasks: {self.total_tasks} total, {self.successful_tasks} success, {self.failed_tasks} failed, {self.skipped_tasks} skipped",
        ]
        if self.resumed_from:
            lines.append(f"Resumed from: {self.resumed_from}")
        return "\n".join(lines)
