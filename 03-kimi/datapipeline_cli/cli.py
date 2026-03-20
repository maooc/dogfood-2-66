"""
命令行接口 - datapipeline-cli
"""

# 必须在导入 pandas 之前执行
import warnings
import os
import sys

# 完全抑制 stderr 中的 NumPy/Pandas 兼容性错误
os.environ['NUMEXPR_NUM_THREADS'] = '1'
os.environ['NUMEXPR_MAX_THREADS'] = '1'
os.environ['PANDAS_SILENCE_NO_NUMEXPR'] = '1'
warnings.filterwarnings('ignore', category=DeprecationWarning)
warnings.filterwarnings('ignore', category=UserWarning)
warnings.filterwarnings('ignore', message='.*_ARRAY_API.*')
warnings.filterwarnings('ignore', message='.*NumPy 1.x.*')
warnings.filterwarnings('ignore', message='.*numexpr.*')
warnings.filterwarnings('ignore', message='.*bottleneck.*')

import json
from pathlib import Path
from typing import Optional

import click
from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.text import Text
from rich import box

from . import __version__
from .config_parser import ConfigParser, ConfigValidationError
from .pipeline_engine import PipelineEngine


console = Console()


def print_success(message: str):
    """打印成功消息"""
    console.print(f"✓ {message}", style="green")


def print_error(message: str):
    """打印错误消息"""
    console.print(f"✗ {message}", style="red")


def print_warning(message: str):
    """打印警告消息"""
    console.print(f"⚠ {message}", style="yellow")


def print_info(message: str):
    """打印信息消息"""
    console.print(f"ℹ {message}", style="blue")


@click.group(name="datapipeline-cli")
@click.version_option(version=__version__, prog_name="datapipeline-cli")
@click.option('--verbose', '-v', is_flag=True, help='启用详细输出')
@click.pass_context
def cli(ctx, verbose):
    """
    DataPipeline CLI - 本地数据处理流水线工具

    支持从 YAML 配置定义多阶段任务，包括加载、清洗、转换、聚合、导出等操作。
    真实读写本地数据文件，支持任务依赖、失败重试、断点续跑。
    """
    ctx.ensure_object(dict)
    ctx.obj['verbose'] = verbose


@cli.command(name="run")
@click.argument('config_file', type=click.Path(exists=True))
@click.option('--task', '-t', multiple=True, help='指定要运行的任务（可多次使用）')
@click.option('--output-dir', '-o', help='输出目录')
@click.option('--resume', '-r', is_flag=True, help='从上次失败处恢复执行')
@click.pass_context
def run_command(ctx, config_file: str, task: tuple, output_dir: Optional[str], resume: bool):
    """
    运行数据流水线

    CONFIG_FILE: YAML 配置文件路径
    """
    try:
        config = ConfigParser(config_file).parse()

        # 确定结果文件路径
        resume_from = None
        if resume:
            log_dir = Path(output_dir) if output_dir else Path(config.output_dir) / "logs"
            latest_result = log_dir / f"{config.name}_latest_result.json"
            if latest_result.exists():
                resume_from = str(latest_result)
                print_info(f"将从上次结果恢复: {latest_result}")
            else:
                print_warning("未找到上次执行结果，将从头开始")

        engine = PipelineEngine(config, log_dir=output_dir, resume_from=resume_from)

        print_info(f"加载流水线: {config.name}")
        print_info(f"版本: {config.version}")
        if config.description:
            print_info(f"描述: {config.description}")

        task_filter = list(task) if task else None
        if task_filter:
            print_info(f"指定任务: {', '.join(task_filter)}")

        console.print()
        result = engine.run(task_filter=task_filter)

        console.print()
        _print_execution_summary(result)

        if result.status.value == 'failed':
            sys.exit(1)

    except ConfigValidationError as e:
        print_error(f"配置错误: {e}")
        sys.exit(1)
    except Exception as e:
        print_error(f"执行错误: {e}")
        if ctx.obj.get('verbose'):
            console.print_exception()
        sys.exit(1)


def _print_execution_summary(result):
    """打印执行摘要"""
    summary = result.summary

    status_color = "green" if result.status.value == 'success' else "red"
    status_text = Text(f"{result.status.value.upper()}", style=status_color)

    table = Table(box=box.ROUNDED)
    table.add_column("指标", style="cyan")
    table.add_column("值", style="white")

    table.add_row("流水线名称", result.pipeline_name)
    table.add_row("执行状态", status_text)
    table.add_row("总任务数", str(summary.get('total_tasks', 0)))
    table.add_row("成功", str(summary.get('success', 0)), style="green")
    table.add_row("失败", str(summary.get('failed', 0)), style="red" if summary.get('failed', 0) > 0 else "white")
    table.add_row("跳过", str(summary.get('skipped', 0)), style="yellow" if summary.get('skipped', 0) > 0 else "white")
    table.add_row("成功率", summary.get('success_rate', '0%'))
    table.add_row("处理行数", str(summary.get('total_rows_processed', 0)))
    table.add_row("数据文件", str(summary.get('data_files_saved', 0)))
    table.add_row("总耗时", f"{result.duration:.2f} 秒")

    console.print(Panel(table, title="执行摘要", border_style=status_color))

    if result.task_results:
        task_table = Table(box=box.ROUNDED)
        task_table.add_column("任务名称", style="cyan")
        task_table.add_column("状态", style="white")
        task_table.add_column("耗时", style="white")
        task_table.add_column("行数", style="white")
        task_table.add_column("消息", style="white")

        for name, task_result in result.task_results.items():
            status_style = {
                'success': 'green',
                'failed': 'red',
                'skipped': 'yellow',
                'running': 'blue',
                'pending': 'white'
            }.get(task_result.status.value, 'white')

            rows = str(task_result.output.get('rows', '-')) if task_result.output else '-'
            msg = task_result.message[:40] + "..." if len(task_result.message) > 40 else task_result.message

            task_table.add_row(
                name,
                Text(task_result.status.value, style=status_style),
                f"{task_result.duration:.2f}s",
                rows,
                msg
            )

        console.print(Panel(task_table, title="任务详情", border_style="blue"))


@cli.command(name="validate")
@click.argument('config_file', type=click.Path(exists=True))
def validate_command(config_file: str):
    """
    验证 YAML 配置文件

    CONFIG_FILE: YAML 配置文件路径
    """
    try:
        parser = ConfigParser(config_file)
        errors = parser.validate_only()

        if errors:
            print_error("配置验证失败:")
            for error in errors:
                console.print(f"  - {error}", style="red")
            sys.exit(1)
        else:
            config = parser.parse()
            print_success("配置验证通过!")
            print_info(f"流水线名称: {config.name}")
            print_info(f"任务数量: {len(config.tasks)}")

    except Exception as e:
        print_error(f"验证失败: {e}")
        sys.exit(1)


@cli.command(name="list")
@click.argument('config_file', type=click.Path(exists=True))
@click.option('--format', 'output_format', type=click.Choice(['table', 'json']), default='table',
              help='输出格式')
def list_command(config_file: str, output_format: str):
    """
    列出流水线中的所有任务

    CONFIG_FILE: YAML 配置文件路径
    """
    try:
        config = ConfigParser(config_file).parse()
        engine = PipelineEngine(config)
        tasks = engine.list_tasks()

        if output_format == 'json':
            console.print(json.dumps(tasks, ensure_ascii=False, indent=2))
        else:
            table = Table(box=box.ROUNDED)
            table.add_column("任务名称", style="cyan")
            table.add_column("类型", style="magenta")
            table.add_column("描述", style="white")
            table.add_column("依赖", style="yellow")
            table.add_column("启用", style="green")
            table.add_column("重试", style="blue")

            for task in tasks:
                deps = ", ".join(task['depends_on']) if task['depends_on'] else "-"
                table.add_row(
                    task['name'],
                    task['type'],
                    task['description'][:30] + "..." if len(task['description']) > 30 else task['description'],
                    deps,
                    "✓" if task['enabled'] else "✗",
                    str(task['retry_count'])
                )

            console.print(Panel(table, title=f"任务列表 - {config.name}", border_style="blue"))
            print_info(f"共 {len(tasks)} 个任务")

    except Exception as e:
        print_error(f"列出任务失败: {e}")
        sys.exit(1)


@cli.command(name="retry")
@click.argument('config_file', type=click.Path(exists=True))
@click.option('--task', '-t', help='要重试的特定任务名称（可选，默认自动检测失败任务）')
@click.option('--output-dir', '-o', help='输出目录')
@click.option('--from-failed', '-f', is_flag=True, default=True, help='从失败任务开始继续执行（默认启用）')
@click.option('--all-failed', '-a', is_flag=True, help='重试所有失败的任务')
@click.pass_context
def retry_command(ctx, config_file: str, task: Optional[str], output_dir: Optional[str], 
                  from_failed: bool, all_failed: bool):
    """
    重试失败的任务，自动从上次失败处恢复

    CONFIG_FILE: YAML 配置文件路径

    示例:
        # 自动检测并恢复上次失败的任务
        datapipeline-cli retry pipeline.yaml
        
        # 重试特定任务
        datapipeline-cli retry pipeline.yaml -t 清洗任务
        
        # 仅重试特定任务，不执行下游
        datapipeline-cli retry pipeline.yaml -t 清洗任务 --no-from-failed
        
        # 重试所有失败的任务
        datapipeline-cli retry pipeline.yaml --all-failed
    """
    try:
        config = ConfigParser(config_file).parse()

        # 查找上次执行结果
        log_dir = Path(output_dir) if output_dir else Path(config.output_dir) / "logs"
        latest_result = log_dir / f"{config.name}_latest_result.json"

        if not latest_result.exists():
            print_warning("未找到上次执行结果，将从头开始执行")
            engine = PipelineEngine(config, log_dir=output_dir)
            result = engine.run()
            _print_execution_summary(result)
            if result.status.value == 'failed':
                sys.exit(1)
            return

        # 加载上次执行结果
        import json
        with open(latest_result, 'r', encoding='utf-8') as f:
            last_result = json.load(f)

        # 获取失败的任务
        failed_tasks = [
            name for name, tr in last_result.get('task_results', {}).items()
            if tr.get('status') == 'failed'
        ]
        
        # 如果没有指定任务，自动检测
        if not task:
            if failed_tasks:
                if all_failed:
                    # 重试所有失败的任务
                    tasks_to_retry = failed_tasks
                    print_info(f"将重试所有失败的任务: {', '.join(tasks_to_retry)}")
                else:
                    # 找到第一个失败的任务及其后续依赖链
                    first_failed = failed_tasks[0]
                    print_info(f"检测到失败任务: {first_failed}")
                    tasks_to_retry = [first_failed]
            else:
                print_success("上次执行没有失败任务")
                return
        else:
            # 验证指定任务是否存在
            task_names = [t.name for t in config.tasks]
            if task not in task_names:
                print_error(f"任务 '{task}' 不存在")
                print_info(f"可用任务: {', '.join(task_names)}")
                sys.exit(1)
            tasks_to_retry = [task]

        # 构建需要执行的任务列表（包括依赖）
        if from_failed:
            # 找到这些任务及其所有下游任务
            tasks_to_run = set(tasks_to_retry)
            changed = True
            while changed:
                changed = False
                for t in config.tasks:
                    if t.name not in tasks_to_run:
                        # 如果该任务依赖已选中的任务，则加入
                        if any(dep in tasks_to_run for dep in t.depends_on):
                            tasks_to_run.add(t.name)
                            changed = True
            tasks_to_run = list(tasks_to_run)
        else:
            tasks_to_run = tasks_to_retry

        # 按拓扑排序顺序排列任务
        engine = PipelineEngine(config, log_dir=output_dir, resume_from=str(latest_result))
        
        print_info(f"将执行以下任务: {', '.join(tasks_to_run)}")
        result = engine.run(task_filter=tasks_to_run)

        console.print()
        _print_execution_summary(result)

        if result.status.value == 'failed':
            sys.exit(1)

    except Exception as e:
        print_error(f"重试失败: {e}")
        if ctx.obj.get('verbose'):
            console.print_exception()
        sys.exit(1)


@cli.command(name="show")
@click.argument('config_file', type=click.Path(exists=True))
@click.option('--output', '-o', type=click.Path(), help='输出文件路径')
def show_command(config_file: str, output: Optional[str]):
    """
    显示流水线配置详情

    CONFIG_FILE: YAML 配置文件路径
    """
    try:
        config = ConfigParser(config_file).parse()

        info = {
            "name": config.name,
            "version": config.version,
            "description": config.description,
            "log_level": config.log_level,
            "output_dir": config.output_dir,
            "global_params": config.global_params,
            "tasks": [
                {
                    "name": t.name,
                    "type": t.type.value,
                    "description": t.description,
                    "depends_on": t.depends_on,
                    "retry_count": t.retry_count,
                    "retry_delay": t.retry_delay,
                    "timeout": t.timeout,
                    "enabled": t.enabled,
                    "params": t.params
                }
                for t in config.tasks
            ]
        }

        output_str = json.dumps(info, ensure_ascii=False, indent=2)

        if output:
            with open(output, 'w', encoding='utf-8') as f:
                f.write(output_str)
            print_success(f"配置详情已保存: {output}")
        else:
            console.print(output_str)

    except Exception as e:
        print_error(f"显示配置失败: {e}")
        sys.exit(1)


@cli.command(name="status")
@click.argument('config_file', type=click.Path(exists=True))
@click.option('--output-dir', '-o', help='输出目录')
def status_command(config_file: str, output_dir: Optional[str]):
    """
    查看流水线上次执行状态

    CONFIG_FILE: YAML 配置文件路径
    """
    try:
        config = ConfigParser(config_file).parse()
        log_dir = Path(output_dir) if output_dir else Path(config.output_dir) / "logs"
        latest_result = log_dir / f"{config.name}_latest_result.json"

        if not latest_result.exists():
            print_warning("未找到上次执行结果")
            return

        with open(latest_result, 'r', encoding='utf-8') as f:
            result = json.load(f)

        status = result.get('status', 'unknown')
        status_color = 'green' if status == 'success' else 'red' if status == 'failed' else 'yellow'

        print_info(f"流水线: {result.get('pipeline_name')}")
        console.print(f"状态: [bold {status_color}]{status.upper()}[/]")
        print_info(f"执行时间: {result.get('start_time')}")
        print_info(f"总耗时: {result.get('duration', 0):.2f} 秒")

        summary = result.get('summary', {})
        print_info(f"任务统计: 成功 {summary.get('success', 0)} / "
                  f"失败 {summary.get('failed', 0)} / "
                  f"跳过 {summary.get('skipped', 0)}")

        # 显示失败的任务
        failed_tasks = [
            name for name, tr in result.get('task_results', {}).items()
            if tr.get('status') == 'failed'
        ]
        if failed_tasks:
            print_error(f"失败任务: {', '.join(failed_tasks)}")

    except Exception as e:
        print_error(f"查看状态失败: {e}")
        sys.exit(1)


def main():
    """入口函数"""
    # 在导入 pandas 后再次抑制 stderr 中的警告
    import io
    import contextlib

    # 捕获并丢弃 pandas 导入期间的警告
    stderr_capture = io.StringIO()
    with contextlib.redirect_stderr(stderr_capture):
        cli()


if __name__ == '__main__':
    main()
