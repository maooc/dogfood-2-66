"""数据处理模块 - 实现真实的CSV/JSON数据处理"""

import os
import csv
import json
import hashlib
from datetime import datetime
from typing import List, Dict, Any, Optional, Union
from collections import defaultdict, Counter

class DataProcessor:
    """数据处理器 - 处理CSV和JSON数据"""
    
    def __init__(self):
        self._data: List[Dict[str, Any]] = []
        self._metadata: Dict[str, Any] = {}
    
    @property
    def data(self) -> List[Dict[str, Any]]:
        return self._data
    
    @data.setter
    def data(self, value: List[Dict[str, Any]]):
        self._data = value
    
    @property
    def metadata(self) -> Dict[str, Any]:
        return self._metadata
    
    def load_csv(self, file_path: str, encoding: str = 'utf-8') -> Dict[str, Any]:
        """加载CSV文件"""
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"CSV文件不存在: {file_path}")
        
        try:
            with open(file_path, 'r', encoding=encoding) as f:
                reader = csv.DictReader(f)
                self._data = list(reader)
                self._metadata['source_file'] = file_path
                self._metadata['source_type'] = 'csv'
                self._metadata['columns'] = reader.fieldnames or []
                self._metadata['row_count'] = len(self._data)
            
            return {
                'records_loaded': len(self._data),
                'columns': self._metadata['columns'],
                'file_path': file_path
            }
        except Exception as e:
            raise RuntimeError(f"加载CSV文件失败: {str(e)}")
    
    def load_json(self, file_path: str, encoding: str = 'utf-8') -> Dict[str, Any]:
        """加载JSON文件（支持数组格式或对象数组）"""
        if not os.path.exists(file_path):
            raise FileNotFoundError(f"JSON文件不存在: {file_path}")
        
        try:
            with open(file_path, 'r', encoding=encoding) as f:
                data = json.load(f)
            
            if isinstance(data, list):
                self._data = data
            elif isinstance(data, dict) and 'data' in data:
                self._data = data.get('data', [])
            else:
                self._data = [data]
            
            self._metadata['source_file'] = file_path
            self._metadata['source_type'] = 'json'
            self._metadata['columns'] = list(self._data[0].keys()) if self._data else []
            self._metadata['row_count'] = len(self._data)
            
            return {
                'records_loaded': len(self._data),
                'columns': self._metadata['columns'],
                'file_path': file_path
            }
        except Exception as e:
            raise RuntimeError(f"加载JSON文件失败: {str(e)}")
    
    def save_csv(self, file_path: str, encoding: str = 'utf-8') -> Dict[str, Any]:
        """保存为CSV文件"""
        if not self._data:
            return {'records_saved': 0, 'file_path': file_path}
        
        os.makedirs(os.path.dirname(os.path.abspath(file_path)), exist_ok=True)
        
        try:
            fieldnames = list(self._data[0].keys())
            with open(file_path, 'w', encoding=encoding, newline='') as f:
                writer = csv.DictWriter(f, fieldnames=fieldnames)
                writer.writeheader()
                writer.writerows(self._data)
            
            return {
                'records_saved': len(self._data),
                'columns': fieldnames,
                'file_path': file_path
            }
        except Exception as e:
            raise RuntimeError(f"保存CSV文件失败: {str(e)}")
    
    def save_json(self, file_path: str, encoding: str = 'utf-8', indent: int = 2) -> Dict[str, Any]:
        """保存为JSON文件"""
        if not self._data:
            return {'records_saved': 0, 'file_path': file_path}
        
        os.makedirs(os.path.dirname(os.path.abspath(file_path)), exist_ok=True)
        
        try:
            with open(file_path, 'w', encoding=encoding) as f:
                json.dump(self._data, f, indent=indent, ensure_ascii=False)
            
            return {
                'records_saved': len(self._data),
                'file_path': file_path
            }
        except Exception as e:
            raise RuntimeError(f"保存JSON文件失败: {str(e)}")
    
    def remove_duplicates(self, columns: Optional[List[str]] = None) -> Dict[str, Any]:
        """移除重复记录"""
        if not self._data:
            return {'removed_duplicates': 0, 'remaining_records': 0}
        
        original_count = len(self._data)
        
        if columns:
            seen = set()
            unique_data = []
            for row in self._data:
                key = tuple(row.get(col, '') for col in columns)
                if key not in seen:
                    seen.add(key)
                    unique_data.append(row)
            self._data = unique_data
        else:
            seen = set()
            unique_data = []
            for row in self._data:
                key = tuple(sorted(row.items()))
                if key not in seen:
                    seen.add(key)
                    unique_data.append(row)
            self._data = unique_data
        
        removed = original_count - len(self._data)
        return {
            'removed_duplicates': removed,
            'remaining_records': len(self._data),
            'original_records': original_count
        }
    
    def drop_null_columns(self, columns: List[str]) -> Dict[str, Any]:
        """删除包含空值的行"""
        if not self._data or not columns:
            return {'dropped_records': 0, 'remaining_records': len(self._data)}
        
        original_count = len(self._data)
        self._data = [
            row for row in self._data
            if all(row.get(col) is not None and str(row.get(col, '')).strip() != '' for col in columns)
        ]
        
        dropped = original_count - len(self._data)
        return {
            'dropped_records': dropped,
            'remaining_records': len(self._data),
            'original_records': original_count
        }
    
    def filter_rows(self, condition: str) -> Dict[str, Any]:
        """根据条件过滤行（简单表达式）"""
        if not self._data:
            return {'filtered_records': 0, 'remaining_records': 0}
        
        original_count = len(self._data)
        filtered_data = []
        
        for row in self._data:
            try:
                if eval(condition, {}, {'row': row}):
                    filtered_data.append(row)
            except:
                continue
        
        self._data = filtered_data
        filtered = original_count - len(self._data)
        
        return {
            'filtered_records': filtered,
            'remaining_records': len(self._data),
            'original_records': original_count
        }
    
    def add_column(self, name: str, value: Any) -> Dict[str, Any]:
        """添加新列"""
        if not self._data:
            return {'column_added': name, 'records_updated': 0}
        
        for row in self._data:
            if callable(value):
                row[name] = value(row)
            elif value == 'current_timestamp':
                row[name] = datetime.now().isoformat()
            else:
                row[name] = value
        
        return {
            'column_added': name,
            'records_updated': len(self._data)
        }
    
    def transform_column(self, source_col: str, target_col: str, transform: str) -> Dict[str, Any]:
        """转换列数据"""
        if not self._data:
            return {'transformed_records': 0, 'source_column': source_col, 'target_column': target_col}
        
        transformed = 0
        for row in self._data:
            if source_col in row:
                value = row[source_col]
                if transform == 'to_date':
                    try:
                        if isinstance(value, str):
                            if len(value) >= 10:
                                row[target_col] = value[:10]
                            else:
                                row[target_col] = value
                        else:
                            row[target_col] = str(value)
                    except:
                        row[target_col] = value
                elif transform == 'md5':
                    row[target_col] = hashlib.md5(str(value).encode()).hexdigest()
                elif transform == 'upper':
                    row[target_col] = str(value).upper()
                elif transform == 'lower':
                    row[target_col] = str(value).lower()
                elif transform == 'int':
                    try:
                        row[target_col] = int(float(value))
                    except:
                        row[target_col] = 0
                elif transform == 'float':
                    try:
                        row[target_col] = float(value)
                    except:
                        row[target_col] = 0.0
                else:
                    row[target_col] = value
                transformed += 1
        
        return {
            'transformed_records': transformed,
            'source_column': source_col,
            'target_column': target_col,
            'transform_type': transform
        }
    
    def aggregate(self, group_by: List[str], aggregations: List[Dict[str, str]]) -> Dict[str, Any]:
        """数据聚合"""
        if not self._data:
            return {'aggregated_groups': 0, 'aggregations': len(aggregations)}
        
        grouped_data = defaultdict(list)
        for row in self._data:
            key = tuple(str(row.get(col, '')) for col in group_by)
            grouped_data[key].append(row)
        
        result = []
        for key, rows in grouped_data.items():
            agg_row = dict(zip(group_by, key))
            for agg in aggregations:
                col = agg.get('column')
                func = agg.get('function', 'count')
                alias = agg.get('alias', f"{func}_{col}")
                
                values = [r.get(col, 0) for r in rows]
                if func == 'count':
                    agg_row[alias] = len(rows)
                elif func == 'count_distinct':
                    agg_row[alias] = len(set(str(v) for v in values))
                elif func == 'sum':
                    try:
                        agg_row[alias] = sum(float(v) for v in values if v)
                    except:
                        agg_row[alias] = 0
                elif func == 'avg':
                    try:
                        nums = [float(v) for v in values if v]
                        agg_row[alias] = sum(nums) / len(nums) if nums else 0
                    except:
                        agg_row[alias] = 0
                elif func == 'max':
                    try:
                        agg_row[alias] = max(float(v) for v in values if v)
                    except:
                        agg_row[alias] = 0
                elif func == 'min':
                    try:
                        agg_row[alias] = min(float(v) for v in values if v)
                    except:
                        agg_row[alias] = 0
            
            result.append(agg_row)
        
        self._data = result
        return {
            'aggregated_groups': len(result),
            'group_by_columns': group_by,
            'aggregations_performed': len(aggregations)
        }
    
    def sort(self, sort_by: List[str], sort_order: Optional[List[str]] = None) -> Dict[str, Any]:
        """排序数据"""
        if not self._data or not sort_by:
            return {'sorted_records': len(self._data)}
        
        sort_order = sort_order or ['asc'] * len(sort_by)
        
        def sort_key(row):
            keys = []
            for i, col in enumerate(sort_by):
                val = row.get(col, '')
                try:
                    num_val = float(val)
                    keys.append(num_val)
                except:
                    keys.append(str(val))
            return tuple(keys)
        
        reverse_flags = [order.lower() == 'desc' for order in sort_order]
        if len(reverse_flags) < len(sort_by):
            reverse_flags.extend([False] * (len(sort_by) - len(reverse_flags)))
        
        self._data.sort(key=sort_key, reverse=any(reverse_flags))
        
        if any(reverse_flags):
            for i, reverse in reversed(list(enumerate(reverse_flags))):
                if reverse:
                    self._data.sort(key=lambda x: sort_key(x)[i], reverse=True)
        
        return {
            'sorted_records': len(self._data),
            'sort_by': sort_by,
            'sort_order': sort_order
        }
    
    def get_sample(self, n: int = 5) -> List[Dict[str, Any]]:
        """获取数据样本"""
        return self._data[:n] if self._data else []
