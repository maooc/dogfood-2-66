"""测试数据处理模块"""

import os
import tempfile
import pytest
import csv
import json

from datapipeline_cli.data_processor import DataProcessor

class TestDataProcessor:
    """测试 DataProcessor 类"""
    
    @pytest.fixture
    def sample_data(self):
        """示例数据"""
        return [
            {"id": "1", "name": "Alice", "age": "30", "city": "New York"},
            {"id": "2", "name": "Bob", "age": "25", "city": "Los Angeles"},
            {"id": "3", "name": "Charlie", "age": "35", "city": "Chicago"},
            {"id": "1", "name": "Alice", "age": "30", "city": "New York"},  # 重复
            {"id": "4", "name": "", "age": "28", "city": ""},  # 空值
        ]
    
    @pytest.fixture
    def temp_csv_file(self, sample_data):
        """临时 CSV 文件"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.csv', delete=False) as f:
            writer = csv.DictWriter(f, fieldnames=["id", "name", "age", "city"])
            writer.writeheader()
            writer.writerows(sample_data)
        yield f.name
        os.unlink(f.name)
    
    @pytest.fixture
    def temp_json_file(self, sample_data):
        """临时 JSON 文件"""
        with tempfile.NamedTemporaryFile(mode='w', suffix='.json', delete=False) as f:
            json.dump(sample_data, f)
        yield f.name
        os.unlink(f.name)
    
    def test_load_csv(self, temp_csv_file):
        """测试加载 CSV 文件"""
        processor = DataProcessor()
        result = processor.load_csv(temp_csv_file)
        
        assert result['records_loaded'] == 5
        assert len(processor.data) == 5
        assert processor.data[0]['name'] == 'Alice'
    
    def test_load_json(self, temp_json_file):
        """测试加载 JSON 文件"""
        processor = DataProcessor()
        result = processor.load_json(temp_json_file)
        
        assert result['records_loaded'] == 5
        assert len(processor.data) == 5
        assert processor.data[0]['name'] == 'Alice'
    
    def test_save_csv(self, sample_data):
        """测试保存 CSV 文件"""
        processor = DataProcessor()
        processor.data = sample_data
        
        with tempfile.NamedTemporaryFile(suffix='.csv', delete=False) as f:
            filepath = f.name
        
        try:
            result = processor.save_csv(filepath)
            assert result['records_saved'] == 5
            
            with open(filepath, 'r') as f:
                reader = csv.DictReader(f)
                data = list(reader)
                assert len(data) == 5
        finally:
            if os.path.exists(filepath):
                os.unlink(filepath)
    
    def test_save_json(self, sample_data):
        """测试保存 JSON 文件"""
        processor = DataProcessor()
        processor.data = sample_data
        
        with tempfile.NamedTemporaryFile(suffix='.json', delete=False) as f:
            filepath = f.name
        
        try:
            result = processor.save_json(filepath)
            assert result['records_saved'] == 5
            
            with open(filepath, 'r') as f:
                data = json.load(f)
                assert len(data) == 5
        finally:
            if os.path.exists(filepath):
                os.unlink(filepath)
    
    def test_remove_duplicates(self, sample_data):
        """测试移除重复记录"""
        processor = DataProcessor()
        processor.data = sample_data
        
        result = processor.remove_duplicates()
        assert result['removed_duplicates'] == 1
        assert result['remaining_records'] == 4
        assert len(processor.data) == 4
    
    def test_remove_duplicates_by_columns(self, sample_data):
        """测试按列移除重复记录"""
        processor = DataProcessor()
        processor.data = sample_data
        
        result = processor.remove_duplicates(columns=['id'])
        assert result['removed_duplicates'] == 1
        assert result['remaining_records'] == 4
    
    def test_drop_null_columns(self, sample_data):
        """测试删除包含空值的行"""
        processor = DataProcessor()
        processor.data = sample_data
        
        result = processor.drop_null_columns(['name', 'city'])
        assert result['dropped_records'] == 1
        assert result['remaining_records'] == 4
    
    def test_filter_rows(self, sample_data):
        """测试按条件过滤行"""
        processor = DataProcessor()
        processor.data = sample_data
        
        result = processor.filter_rows("int(row['age']) > 28")
        assert result['filtered_records'] == 2
        assert result['remaining_records'] == 3
    
    def test_add_column(self, sample_data):
        """测试添加新列"""
        processor = DataProcessor()
        processor.data = sample_data
        
        result = processor.add_column('status', 'active')
        assert result['column_added'] == 'status'
        assert result['records_updated'] == 5
        assert all(row['status'] == 'active' for row in processor.data)
    
    def test_transform_column(self, sample_data):
        """测试转换列数据"""
        processor = DataProcessor()
        processor.data = sample_data
        
        result = processor.transform_column('name', 'name_upper', 'upper')
        assert result['transformed_records'] == 5
        assert processor.data[0]['name_upper'] == 'ALICE'
    
    def test_transform_to_int(self, sample_data):
        """测试转换为整数"""
        processor = DataProcessor()
        processor.data = sample_data
        
        result = processor.transform_column('age', 'age_int', 'int')
        assert result['transformed_records'] == 5
        assert processor.data[0]['age_int'] == 30
    
    def test_aggregate(self, sample_data):
        """测试数据聚合"""
        processor = DataProcessor()
        processor.data = sample_data
        
        result = processor.aggregate(
            group_by=['city'],
            aggregations=[
                {'column': 'id', 'function': 'count', 'alias': 'count'},
                {'column': 'age', 'function': 'sum', 'alias': 'total_age'}
            ]
        )
        
        assert result['aggregated_groups'] > 0
        assert len(processor.data) > 0
    
    def test_sort(self, sample_data):
        """测试数据排序"""
        processor = DataProcessor()
        processor.data = sample_data
        
        result = processor.sort(sort_by=['age'], sort_order=['asc'])
        assert result['sorted_records'] == 5
        assert processor.data[0]['age'] == '25'  # 最年轻的 Bob
        assert processor.data[2]['age'] == '30'  # Alice
    
    def test_get_sample(self, sample_data):
        """测试获取数据样本"""
        processor = DataProcessor()
        processor.data = sample_data
        
        sample = processor.get_sample(2)
        assert len(sample) == 2
        assert sample[0]['name'] == 'Alice'
    
    def test_empty_data_operations(self):
        """测试空数据操作"""
        processor = DataProcessor()
        
        result = processor.remove_duplicates()
        assert result['removed_duplicates'] == 0
        
        result = processor.drop_null_columns(['name'])
        assert result['dropped_records'] == 0
        
        result = processor.filter_rows("1 == 1")
        assert result['filtered_records'] == 0
