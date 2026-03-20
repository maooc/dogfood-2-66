"""测试配置加载模块"""

import os
import tempfile
import pytest
import yaml

from datapipeline_cli.config_loader import ConfigLoader
from datapipeline_cli.exceptions import ConfigError, ValidationError

class TestConfigLoader:
    """测试 ConfigLoader 类"""
    
    @pytest.fixture
    def valid_config_content(self):
        """有效配置内容"""
        return {
            'name': '测试流水线',
            'version': '1.0.0',
            'description': '测试描述',
            'variables': {
                'input_path': './data/input',
                'output_path': './data/output'
            },
            'tasks': [
                {
                    'name': '数据清洗',
                    'type': 'clean',
                    'description': '清洗数据',
                    'parameters': {
                        'input_file': '${input_path}/data.csv'
                    }
                },
                {
                    'name': '数据转换',
                    'type': 'transform',
                    'dependencies': ['数据清洗'],
                    'parameters': {}
                }
            ]
        }
    
    @pytest.fixture
    def temp_config_file(self, valid_config_content):
        """临时配置文件"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            yaml.dump(valid_config_content, f)
        yield f.name
        os.unlink(f.name)
    
    @pytest.fixture
    def invalid_config_no_name(self):
        """缺少名称的无效配置"""
        return {
            'version': '1.0.0',
            'tasks': [
                {'name': '任务1', 'type': 'clean'}
            ]
        }
    
    @pytest.fixture
    def invalid_config_circular_dep(self):
        """循环依赖配置"""
        return {
            'name': '循环依赖测试',
            'version': '1.0.0',
            'tasks': [
                {'name': '任务A', 'type': 'clean', 'dependencies': ['任务B']},
                {'name': '任务B', 'type': 'transform', 'dependencies': ['任务A']}
            ]
        }
    
    def test_load_valid_config(self, temp_config_file):
        """测试加载有效配置"""
        loader = ConfigLoader()
        config = loader.load_pipeline_config(temp_config_file)
        
        assert config.name == '测试流水线'
        assert config.version == '1.0.0'
        assert len(config.tasks) == 2
        assert config.tasks[0].name == '数据清洗'
        assert config.tasks[1].dependencies == ['数据清洗']
    
    def test_variable_substitution(self, temp_config_file):
        """测试变量替换"""
        loader = ConfigLoader()
        config = loader.load_pipeline_config(temp_config_file)
        
        clean_task = next(t for t in config.tasks if t.name == '数据清洗')
        assert clean_task.parameters['input_file'] == './data/input/data.csv'
    
    def test_validate_valid_config(self, temp_config_file):
        """测试验证有效配置"""
        loader = ConfigLoader()
        config = loader.load_pipeline_config(temp_config_file)
        
        assert loader.validate_pipeline_config(config) == True
    
    def test_load_nonexistent_file(self):
        """测试加载不存在的文件"""
        loader = ConfigLoader()
        
        with pytest.raises(ConfigError):
            loader.load_pipeline_config('/nonexistent/path/config.yaml')
    
    def test_invalid_yaml_file(self):
        """测试加载无效的 YAML 文件"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            f.write('invalid: yaml: content: - [')
        filepath = f.name
        
        try:
            loader = ConfigLoader()
            with pytest.raises(ConfigError):
                loader.load_pipeline_config(filepath)
        finally:
            os.unlink(filepath)
    
    def test_config_missing_name(self, invalid_config_no_name):
        """测试缺少名称的配置"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            yaml.dump(invalid_config_no_name, f)
        filepath = f.name
        
        try:
            loader = ConfigLoader()
            with pytest.raises(ConfigError):
                loader.load_pipeline_config(filepath)
        finally:
            os.unlink(filepath)
    
    def test_invalid_task_type(self):
        """测试无效的任务类型"""
        invalid_config = {
            'name': '测试',
            'version': '1.0.0',
            'tasks': [
                {'name': '任务1', 'type': 'invalid_type'}
            ]
        }
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            yaml.dump(invalid_config, f)
        filepath = f.name
        
        try:
            loader = ConfigLoader()
            with pytest.raises(ConfigError):
                loader.load_pipeline_config(filepath)
        finally:
            os.unlink(filepath)
    
    def test_circular_dependency_detection(self, invalid_config_circular_dep):
        """测试循环依赖检测"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            yaml.dump(invalid_config_circular_dep, f)
        filepath = f.name
        
        try:
            loader = ConfigLoader()
            config = loader.load_pipeline_config(filepath)
            with pytest.raises(ValidationError):
                loader.validate_pipeline_config(config)
        finally:
            os.unlink(filepath)
    
    def test_unknown_dependency(self):
        """测试未知依赖"""
        invalid_config = {
            'name': '测试',
            'version': '1.0.0',
            'tasks': [
                {'name': '任务1', 'type': 'clean', 'dependencies': ['不存在的任务']}
            ]
        }
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            yaml.dump(invalid_config, f)
        filepath = f.name
        
        try:
            loader = ConfigLoader()
            config = loader.load_pipeline_config(filepath)
            with pytest.raises(ValidationError):
                loader.validate_pipeline_config(config)
        finally:
            os.unlink(filepath)
    
    def test_env_variable_substitution(self, monkeypatch):
        """测试环境变量替换"""
        monkeypatch.setenv('TEST_INPUT_PATH', '/env/test/path')
        
        config_content = {
            'name': '测试环境变量',
            'version': '1.0.0',
            'variables': {
                'input_path': '${TEST_INPUT_PATH}'
            },
            'tasks': [
                {
                    'name': '任务1',
                    'type': 'clean',
                    'parameters': {
                        'input_file': '${input_path}/data.csv'
                    }
                }
            ]
        }
        
        with tempfile.NamedTemporaryFile(mode='w', suffix='.yaml', delete=False) as f:
            yaml.dump(config_content, f)
        filepath = f.name
        
        try:
            loader = ConfigLoader()
            config = loader.load_pipeline_config(filepath)
            assert config.tasks[0].parameters['input_file'] == '/env/test/path/data.csv'
        finally:
            os.unlink(filepath)
