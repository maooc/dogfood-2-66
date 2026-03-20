"""
配置解析器测试
"""

import pytest
import tempfile
import os

from datapipeline_cli.config_parser import ConfigParser, ConfigValidationError
from datapipeline_cli.models import TaskType


class TestConfigParser:
    """配置解析器测试类"""

    def test_parse_valid_config(self):
        """测试解析有效配置"""
        config_content = """
name: 测试流水线
version: "1.0"
description: 测试描述

tasks:
  - name: 任务1
    type: clean
    description: 清洗任务
    params:
      operations:
        - type: remove_nulls
  - name: 任务2
    type: transform
    description: 转换任务
    depends_on:
      - 任务1
"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            f.write(config_content)
            temp_path = f.name

        try:
            parser = ConfigParser(temp_path)
            config = parser.parse()

            assert config.name == "测试流水线"
            assert config.version == "1.0"
            assert config.description == "测试描述"
            assert len(config.tasks) == 2

            task1 = config.tasks[0]
            assert task1.name == "任务1"
            assert task1.type == TaskType.CLEAN
            assert task1.depends_on == []

            task2 = config.tasks[1]
            assert task2.name == "任务2"
            assert task2.type == TaskType.TRANSFORM
            assert task2.depends_on == ["任务1"]
        finally:
            os.unlink(temp_path)

    def test_missing_tasks(self):
        """测试缺少 tasks 字段"""
        config_content = """
name: 测试流水线
"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            f.write(config_content)
            temp_path = f.name

        try:
            parser = ConfigParser(temp_path)
            with pytest.raises(ConfigValidationError) as exc_info:
                parser.parse()
            assert "缺少必需的 'tasks' 字段" in str(exc_info.value)
        finally:
            os.unlink(temp_path)

    def test_duplicate_task_names(self):
        """测试重复任务名称"""
        config_content = """
name: 测试流水线
tasks:
  - name: 任务1
    type: clean
  - name: 任务1
    type: transform
"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            f.write(config_content)
            temp_path = f.name

        try:
            parser = ConfigParser(temp_path)
            with pytest.raises(ConfigValidationError) as exc_info:
                parser.parse()
            assert "任务名称重复" in str(exc_info.value)
        finally:
            os.unlink(temp_path)

    def test_invalid_task_type(self):
        """测试无效的任务类型"""
        config_content = """
name: 测试流水线
tasks:
  - name: 任务1
    type: invalid_type
"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            f.write(config_content)
            temp_path = f.name

        try:
            parser = ConfigParser(temp_path)
            with pytest.raises(ConfigValidationError) as exc_info:
                parser.parse()
            assert "无效" in str(exc_info.value)
        finally:
            os.unlink(temp_path)

    def test_missing_dependency(self):
        """测试依赖不存在的任务"""
        config_content = """
name: 测试流水线
tasks:
  - name: 任务1
    type: clean
    depends_on:
      - 不存在的任务
"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            f.write(config_content)
            temp_path = f.name

        try:
            parser = ConfigParser(temp_path)
            with pytest.raises(ConfigValidationError) as exc_info:
                parser.parse()
            assert "依赖的任务" in str(exc_info.value)
        finally:
            os.unlink(temp_path)

    def test_circular_dependency(self):
        """测试循环依赖"""
        config_content = """
name: 测试流水线
tasks:
  - name: 任务1
    type: clean
    depends_on:
      - 任务2
  - name: 任务2
    type: transform
    depends_on:
      - 任务1
"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            f.write(config_content)
            temp_path = f.name

        try:
            parser = ConfigParser(temp_path)
            with pytest.raises(ConfigValidationError) as exc_info:
                parser.parse()
            assert "循环依赖" in str(exc_info.value)
        finally:
            os.unlink(temp_path)

    def test_validate_only_with_errors(self):
        """测试仅验证模式（有错误）"""
        config_content = """
name: 测试流水线
"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            f.write(config_content)
            temp_path = f.name

        try:
            parser = ConfigParser(temp_path)
            errors = parser.validate_only()
            assert len(errors) > 0
        finally:
            os.unlink(temp_path)

    def test_validate_only_success(self):
        """测试仅验证模式（成功）"""
        config_content = """
name: 测试流水线
tasks:
  - name: 任务1
    type: clean
"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            f.write(config_content)
            temp_path = f.name

        try:
            parser = ConfigParser(temp_path)
            errors = parser.validate_only()
            assert len(errors) == 0
        finally:
            os.unlink(temp_path)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
