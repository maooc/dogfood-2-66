"""异常定义模块"""

class PipelineError(Exception):
    """流水线基础异常"""
    pass

class ConfigError(PipelineError):
    """配置错误异常"""
    pass

class TaskError(PipelineError):
    """任务执行错误异常"""
    pass

class DependencyError(PipelineError):
    """依赖错误异常"""
    pass

class ValidationError(PipelineError):
    """验证错误异常"""
    pass
