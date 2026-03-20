# DataPipeline CLI

本地数据处理流水线命令行工具，支持从 YAML 配置定义多阶段任务（加载、清洗、转换、聚合、导出），**真实读写本地数据文件**，支持任务依赖、失败重试、断点续跑、运行日志、执行结果摘要。

## 功能特性

- 📝 **YAML 配置**: 使用简单的 YAML 文件定义数据流水线
- 📊 **真实数据处理**: 基于 Pandas 真实读写 CSV/JSON/Parquet/Excel/SQLite 文件
- 🔗 **任务依赖**: 支持任务之间的依赖关系，自动解析执行顺序
- 🔄 **失败重试**: 支持配置重试次数和重试间隔
- ⏯️ **断点续跑**: 支持从上次失败处恢复执行 (`--resume`)
- 🎯 **指定重试**: 可重试特定任务或从失败处继续 (`retry -f`)
- 📊 **执行摘要**: 详细的执行结果统计、数据处理量、任务状态
- 🖥️ **友好界面**: 使用 Rich 库提供美观的命令行输出
- 🧩 **多任务类型**: 内置加载、清洗、转换、聚合、导出、自定义任务类型

## 安装

```bash
pip install -e .
```

依赖包：
- click >= 8.0.0
- pyyaml >= 6.0
- rich >= 13.0.0
- pandas >= 1.5.0
- pyarrow >= 10.0.0
- sqlalchemy >= 1.4.0

## 快速开始

### 1. 创建示例数据

```bash
cd examples
python create_sample_data.py
```

这会生成 `data/sample_data.csv` 和 `data/sales_data.csv` 两个示例文件。

### 2. 创建配置文件

创建 `pipeline.yaml`:

```yaml
name: 数据处理流水线
version: "1.0"
description: 示例数据处理流水线

log_level: INFO
output_dir: ./output

tasks:
  - name: 加载数据
    type: load
    description: 从 CSV 文件加载原始数据
    params:
      source: ./data/sample_data.csv
      format: csv

  - name: 数据清洗
    type: clean
    description: 清洗原始数据
    depends_on:
      - 加载数据
    retry_count: 2
    params:
      operations:
        - type: remove_nulls
          subset: [name, email]
          how: any
        - type: remove_duplicates
          subset: [email]
          keep: first
        - type: trim_whitespace
          columns: [name, city]

  - name: 数据转换
    type: transform
    description: 转换数据格式
    depends_on:
      - 数据清洗
    params:
      transformations:
        - type: rename_column
          old_name: user_name
          new_name: name
        - type: cast_type
          column: age
          dtype: int
        - type: add_column
          column: full_info
          expression: "name + ' - ' + city"

  - name: 导出结果
    type: export
    description: 导出处理结果
    depends_on:
      - 数据转换
    params:
      destination: local
      format: csv
      path: ./output/cleaned_data.csv
```

### 3. 验证配置

```bash
datapipeline-cli validate pipeline.yaml
```

### 4. 列出任务

```bash
datapipeline-cli list pipeline.yaml
```

### 5. 运行流水线

```bash
# 完整运行
datapipeline-cli run pipeline.yaml

# 从上次失败处恢复
datapipeline-cli run pipeline.yaml --resume

# 只运行指定任务
datapipeline-cli run pipeline.yaml -t 加载数据 -t 数据清洗
```

### 6. 查看执行状态

```bash
datapipeline-cli status pipeline.yaml
```

### 7. 重试失败任务

```bash
# 重试特定任务
datapipeline-cli retry pipeline.yaml -t 数据清洗

# 从失败任务开始继续执行
datapipeline-cli retry pipeline.yaml -t 数据清洗 --from-failed
```

### 8. 查看配置详情

```bash
datapipeline-cli show pipeline.yaml
```

## 命令参考

### `run` - 运行流水线

```bash
datapipeline-cli run [OPTIONS] CONFIG_FILE

选项:
  -t, --task TEXT        指定要运行的任务（可多次使用）
  -o, --output-dir TEXT  输出目录
  -r, --resume          从上次失败处恢复执行
  -v, --verbose         启用详细输出
```

### `validate` - 验证配置

```bash
datapipeline-cli validate CONFIG_FILE
```

### `list` - 列出任务

```bash
datapipeline-cli list [OPTIONS] CONFIG_FILE

选项:
  --format [table|json]  输出格式 (默认: table)
```

### `retry` - 重试任务

```bash
datapipeline-cli retry [OPTIONS] CONFIG_FILE

选项:
  -t, --task TEXT      要重试的任务名称 (必需)
  -o, --output-dir TEXT  输出目录
  -f, --from-failed    从失败任务开始继续执行
```

### `status` - 查看状态

```bash
datapipeline-cli status [OPTIONS] CONFIG_FILE

选项:
  -o, --output-dir TEXT  输出目录
```

### `show` - 显示配置

```bash
datapipeline-cli show [OPTIONS] CONFIG_FILE

选项:
  -o, --output TEXT  输出文件路径
```

## 配置说明

### 任务类型

| 类型 | 说明 | 必需参数 |
|------|------|----------|
| `load` | 加载数据 | `source`: 文件路径, `format`: 文件格式 |
| `clean` | 数据清洗 | `operations`: 清洗操作列表 |
| `transform` | 数据转换 | `transformations`: 转换规则列表 |
| `aggregate` | 数据聚合 | `group_by`, `aggregations`: 分组和聚合规则 |
| `export` | 数据导出 | `path`, `format`: 导出配置 |
| `custom` | 自定义任务 | `script`: Python 脚本 |

### 支持的文件格式

- CSV (`.csv`)
- JSON (`.json`)
- Parquet (`.parquet`, `.pq`)
- Excel (`.xlsx`, `.xls`)
- SQLite (`.db`, `.sqlite`, `.sqlite3`)

### 任务配置字段

| 字段 | 类型 | 默认值 | 说明 |
|------|------|--------|------|
| `name` | string | 必需 | 任务名称（唯一） |
| `type` | string | 必需 | 任务类型 |
| `description` | string | "" | 任务描述 |
| `depends_on` | list | [] | 依赖的任务列表 |
| `retry_count` | int | 3 | 失败重试次数 |
| `retry_delay` | int | 5 | 重试间隔（秒） |
| `timeout` | int | 300 | 任务超时（秒） |
| `enabled` | bool | true | 是否启用 |
| `params` | dict | {} | 任务参数 |

### 清洗操作 (clean)

```yaml
operations:
  - type: remove_nulls
    subset: [col1, col2]  # 检查空值的列
    how: any              # 'any' 或 'all'
  
  - type: remove_duplicates
    subset: [col1]        # 去重依据的列
    keep: first           # 'first', 'last', False
  
  - type: trim_whitespace
    columns: [col1, col2] # 要修剪的列
  
  - type: replace_values
    column: col1
    old_value: old
    new_value: new
  
  - type: fill_nulls
    column: col1
    value: 0              # 或 method: ffill/bfill
  
  - type: remove_outliers
    column: col1
    method: iqr           # 'iqr' 或 'zscore'
```

### 转换操作 (transform)

```yaml
transformations:
  - type: rename_column
    old_name: old_col
    new_name: new_col
  
  - type: cast_type
    column: col1
    dtype: int            # int, float, str, datetime, bool
  
  - type: add_column
    column: new_col
    expression: "col1 + col2"  # Pandas 表达式
  
  - type: drop_column
    columns: [col1, col2]
  
  - type: filter_rows
    condition: "age > 18"      # Pandas query 表达式
  
  - type: sort
    columns: [col1]
    ascending: true
```

### 聚合操作 (aggregate)

```yaml
group_by:
  - category
  - region

aggregations:
  - column: amount
    function: sum           # sum, mean, count, min, max, std
    alias: total_amount
  - column: quantity
    function: mean
    alias: avg_quantity
```

### 导出操作 (export)

```yaml
destination: local
format: csv               # csv, json, parquet, xlsx, sqlite
path: ./output/result.csv
index: false              # CSV 参数
orient: records           # JSON 参数
table: data               # SQLite 参数
```

## 输出文件

运行后会在 `output_dir` 目录下生成：

```
output/
├── logs/
│   ├── {pipeline_name}_{timestamp}.log        # 详细日志
│   ├── {pipeline_name}_{timestamp}_result.json # 执行结果
│   └── {pipeline_name}_latest_result.json      # 最新结果（用于恢复）
└── data/
    ├── {task_name}.parquet                     # 每个任务的中间数据
    └── ...
```

## 示例项目

查看 `examples/` 目录获取更多示例配置：

- `basic_pipeline.yaml` - 基础数据清洗流程
- `advanced_pipeline.yaml` - 高级数据处理（多分支聚合）
- `create_sample_data.py` - 生成示例数据

## 测试

```bash
# 运行所有测试
pytest tests/ -v

# 运行特定测试
pytest tests/test_real_pipeline.py -v
```

## 许可证

MIT License
