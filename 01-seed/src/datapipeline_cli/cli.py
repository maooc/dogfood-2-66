"""命令行接口模块"""

import os
import sys
import json
import glob
from datetime import datetime
from typing import Optional
import click

from .config_loader import ConfigLoader
from .executor import PipelineExecutor, TaskExecutor
from .logger import setup_logger, get_log_file_path
from .models import TaskStatus, PipelineConfig
from .exceptions import PipelineError

@click.group()
@click.version_option(version="0.1.0", prog_name="datapipeline-cli")
@click.option("--log-level", default="INFO", help="日志级别 (DEBUG, INFO, WARNING, ERROR)")
@click.option("--log-dir", default="./logs", help="日志目录")
@click.pass_context
def cli(ctx, log_level: str, log_dir: str):
    """数据处理流水线命令行工具"""
    ctx.ensure_object(dict)
    ctx.obj["log_level"] = log_level
    ctx.obj["log_dir"] = log_dir
    os.makedirs(log_dir, exist_ok=True)

def _load_result_file(result_file: str) -> dict:
    """加载结果文件"""
    if not os.path.exists(result_file):
        raise click.ClickException(f"结果文件不存在: {result_file}")
    
    with open(result_file, 'r', encoding='utf-8') as f:
        return json.load(f)

@cli.command()
@click.argument("config_path", type=click.Path(exists=True))
@click.option("--log-file", help="日志文件路径")
@click.option("--verbose", "-v", is_flag=True, help="详细输出")
@click.option("--result-file", help="执行结果保存路径")
@click.pass_context
def run(ctx, config_path: str, log_file: Optional[str], verbose: bool, result_file: Optional[str]):
    """执行数据处理流水线"""
    pipeline_name = os.path.splitext(os.path.basename(config_path))[0]
    
    if not log_file:
        log_file = get_log_file_path(pipeline_name, ctx.obj["log_dir"])
    
    logger = setup_logger(
        name="datapipeline",
        log_level=ctx.obj["log_level"],
        log_file=log_file
    )
    
    try:
        config_loader = ConfigLoader()
        pipeline_config = config_loader.load_pipeline_config(config_path)
        config_loader.validate_pipeline_config(pipeline_config)
        
        click.echo(f"开始执行流水线: {pipeline_config.name} v{pipeline_config.version}")
        click.echo(f"日志文件: {log_file}")
        
        task_executor = TaskExecutor()
        pipeline_executor = PipelineExecutor(task_executor)
        
        result = pipeline_executor.execute_pipeline(pipeline_config)
        
        click.echo("\n" + "="*60)
        click.echo("执行结果摘要:")
        click.echo("="*60)
        click.echo(f"流水线: {result.pipeline_name}")
        click.echo(f"状态: {click.style(result.status.value.upper(), fg='green' if result.status == TaskStatus.SUCCESS else 'red')}")
        click.echo(f"总耗时: {result.duration:.2f} 秒")
        click.echo(f"总任务数: {result.summary['total_tasks']}")
        click.echo(f"成功: {click.style(str(result.summary['successful']), fg='green')}")
        click.echo(f"失败: {click.style(str(result.summary['failed']), fg='red')}")
        click.echo(f"跳过: {click.style(str(result.summary['skipped']), fg='yellow')}")
        
        if verbose or result.status == TaskStatus.FAILED:
            click.echo("\n任务详情:")
            for detail in result.summary["task_details"]:
                status_color = "green" if detail["status"] == "success" else "red" if detail["status"] == "failed" else "yellow"
                click.echo(f"  {detail['name']}: {click.style(detail['status'], fg=status_color)} "
                          f"({detail['duration']:.2f}s, 尝试: {detail['attempt']})")
                if detail["error"]:
                    click.echo(f"    错误: {detail['error']}")
        
        if not result_file:
            result_file = os.path.join(ctx.obj["log_dir"], f"{pipeline_name}_{result.start_time.strftime('%Y%m%d_%H%M%S')}_result.json")
        
        with open(result_file, "w", encoding="utf-8") as f:
            json.dump({
                "pipeline_name": result.pipeline_name,
                "status": result.status.value,
                "start_time": result.start_time.isoformat(),
                "end_time": result.end_time.isoformat() if result.end_time else None,
                "duration": result.duration,
                "summary": result.summary
            }, f, indent=2, ensure_ascii=False)
        
        click.echo(f"\n结果已保存到: {result_file}")
        
        if result.status == TaskStatus.FAILED:
            click.echo(click.style(f"\n提示: 可以使用 'datapipeline-cli retry {result_file}' 重试失败的任务", fg="yellow"))
            sys.exit(1)
        
    except PipelineError as e:
        logger.error(f"流水线执行失败: {str(e)}")
        click.echo(click.style(f"错误: {str(e)}", fg="red"), err=True)
        sys.exit(1)
    except Exception as e:
        logger.exception("未预期的错误")
        click.echo(click.style(f"未预期的错误: {str(e)}", fg="red"), err=True)
        sys.exit(1)

@cli.command()
@click.argument("config_path", type=click.Path(exists=True))
@click.pass_context
def validate(ctx, config_path: str):
    """验证流水线配置文件"""
    try:
        config_loader = ConfigLoader()
        pipeline_config = config_loader.load_pipeline_config(config_path)
        config_loader.validate_pipeline_config(pipeline_config)
        
        click.echo(click.style("配置验证成功!", fg="green"))
        click.echo(f"流水线名称: {pipeline_config.name}")
        click.echo(f"版本: {pipeline_config.version}")
        click.echo(f"描述: {pipeline_config.description}")
        click.echo(f"任务数: {len(pipeline_config.tasks)}")
        
        click.echo("\n任务列表:")
        for task in pipeline_config.tasks:
            deps = ", ".join(task.dependencies) if task.dependencies else "无"
            click.echo(f"  - {task.name} ({task.type.value}): 依赖={deps}, 重试={task.retry_count}次")
        
    except PipelineError as e:
        click.echo(click.style(f"配置验证失败: {str(e)}", fg="red"), err=True)
        sys.exit(1)

@cli.command()
@click.option("--config-dir", default="./pipelines", help="流水线配置目录")
@click.option("--full", "-f", is_flag=True, help="显示完整信息")
@click.pass_context
def list(ctx, config_dir: str, full: bool):
    """列出可用的流水线配置"""
    if not os.path.exists(config_dir):
        click.echo(f"配置目录不存在: {config_dir}")
        sys.exit(1)
    
    config_files = [f for f in os.listdir(config_dir) if f.endswith((".yaml", ".yml"))]
    
    if not config_files:
        click.echo("未找到任何流水线配置文件")
        return
    
    click.echo(f"找到 {len(config_files)} 个流水线配置:")
    click.echo("-" * 60)
    
    for filename in sorted(config_files):
        config_path = os.path.join(config_dir, filename)
        try:
            config_loader = ConfigLoader()
            config = config_loader.load_pipeline_config(config_path)
            click.echo(f"{click.style(filename, fg='cyan')}:")
            click.echo(f"  名称: {config.name}")
            click.echo(f"  版本: {config.version}")
            click.echo(f"  任务数: {len(config.tasks)}")
            if full:
                click.echo(f"  描述: {config.description}")
                click.echo("  任务: " + ", ".join(t.name for t in config.tasks))
            click.echo()
        except Exception as e:
            click.echo(f"{click.style(filename, fg='red')}: 无法解析配置 - {str(e)}")
            click.echo()

@cli.command()
@click.argument("result_file", type=click.Path(exists=True))
@click.option("--failed-only", is_flag=True, default=True, help="只重试失败的任务（默认）")
@click.option("--all", "retry_all", is_flag=True, help="重试所有任务")
@click.option("--verbose", "-v", is_flag=True, help="详细输出")
@click.pass_context
def retry(ctx, result_file: str, failed_only: bool, retry_all: bool):
    """重试失败的流水线任务
    
    RESULT_FILE: 之前执行失败的结果JSON文件路径
    """
    result_data = _load_result_file(result_file)
    
    if result_data.get('status') == 'success':
        click.echo(click.style("该流水线执行已成功，无需重试", fg="green"))
        return
    
    failed_tasks = [
        detail['name']
        for detail in result_data['summary']['task_details']
        if detail['status'] == 'failed'
    ]
    
    if not failed_tasks and not retry_all:
        click.echo(click.style("没有找到失败的任务", fg="yellow"))
        return
    
    click.echo(f"准备重试流水线: {result_data['pipeline_name']}")
    
    if retry_all:
        click.echo("重试模式: 所有任务")
        failed_tasks = None
    else:
        click.echo(f"重试模式: 仅失败任务")
        click.echo(f"失败任务: {', '.join(failed_tasks)}")
    
    config_path = None
    possible_paths = [
        "./pipelines",
        os.path.dirname(result_file),
        "."
    ]
    
    pipeline_name = result_data['pipeline_name']
    for path in possible_paths:
        if not os.path.exists(path):
            continue
        for ext in ['.yaml', '.yml']:
            test_path = os.path.join(path, f"{pipeline_name}{ext}")
            if os.path.exists(test_path):
                config_path = test_path
                break
            for f in os.listdir(path):
                if f.endswith(ext):
                    full_path = os.path.join(path, f)
                    try:
                        loader = ConfigLoader()
                        cfg = loader.load_pipeline_config(full_path)
                        if cfg.name == pipeline_name:
                            config_path = full_path
                            break
                    except:
                        continue
            if config_path:
                break
        if config_path:
            break
    
    if not config_path:
        raise click.ClickException(
            f"无法找到流水线 '{pipeline_name}' 的配置文件。"
            f"请确保配置文件在 ./pipelines 目录下或与结果文件同目录。"
        )
    
    click.echo(f"使用配置文件: {config_path}")
    
    log_file = get_log_file_path(f"{pipeline_name}_retry", ctx.obj["log_dir"])
    logger = setup_logger(
        name="datapipeline",
        log_level=ctx.obj["log_level"],
        log_file=log_file
    )
    
    try:
        config_loader = ConfigLoader()
        pipeline_config = config_loader.load_pipeline_config(config_path)
        config_loader.validate_pipeline_config(pipeline_config)
        
        click.echo(f"重试日志文件: {log_file}")
        click.echo("\n开始重试...")
        
        task_executor = TaskExecutor()
        pipeline_executor = PipelineExecutor(task_executor)
        
        result = pipeline_executor.execute_pipeline(
            pipeline_config,
            failed_tasks=failed_tasks,
            retry_failed=not retry_all
        )
        
        click.echo("\n" + "="*60)
        click.echo("重试执行结果摘要:")
        click.echo("="*60)
        click.echo(f"流水线: {result.pipeline_name}")
        click.echo(f"状态: {click.style(result.status.value.upper(), fg='green' if result.status == TaskStatus.SUCCESS else 'red')}")
        click.echo(f"总耗时: {result.duration:.2f} 秒")
        click.echo(f"总任务数: {result.summary['total_tasks']}")
        click.echo(f"成功: {click.style(str(result.summary['successful']), fg='green')}")
        click.echo(f"失败: {click.style(str(result.summary['failed']), fg='red')}")
        click.echo(f"跳过: {click.style(str(result.summary['skipped']), fg='yellow')}")
        
        if verbose or result.status == TaskStatus.FAILED:
            click.echo("\n任务详情:")
            for detail in result.summary["task_details"]:
                status_color = "green" if detail["status"] == "success" else "red" if detail["status"] == "failed" else "yellow"
                click.echo(f"  {detail['name']}: {click.style(detail['status'], fg=status_color)} "
                          f"({detail['duration']:.2f}s, 尝试: {detail['attempt']})")
                if detail["error"]:
                    click.echo(f"    错误: {detail['error']}")
        
        retry_result_file = os.path.join(
            ctx.obj["log_dir"], 
            f"{pipeline_name}_retry_{result.start_time.strftime('%Y%m%d_%H%M%S')}_result.json"
        )
        
        with open(retry_result_file, "w", encoding="utf-8") as f:
            json.dump({
                "pipeline_name": result.pipeline_name,
                "status": result.status.value,
                "start_time": result.start_time.isoformat(),
                "end_time": result.end_time.isoformat() if result.end_time else None,
                "duration": result.duration,
                "summary": result.summary,
                "retry_from": result_file
            }, f, indent=2, ensure_ascii=False)
        
        click.echo(f"\n重试结果已保存到: {retry_result_file}")
        
        if result.status == TaskStatus.FAILED:
            sys.exit(1)
        
    except PipelineError as e:
        logger.error(f"重试执行失败: {str(e)}")
        click.echo(click.style(f"错误: {str(e)}", fg="red"), err=True)
        sys.exit(1)
    except Exception as e:
        logger.exception("未预期的错误")
        click.echo(click.style(f"未预期的错误: {str(e)}", fg="red"), err=True)
        sys.exit(1)

@cli.command("list-results")
@click.option("--log-dir", default="./logs", help="日志和结果目录")
@click.option("--limit", "-n", default=10, help="显示最近N个结果")
@click.pass_context
def list_results(ctx, log_dir: str, limit: int):
    """列出历史执行结果"""
    result_files = glob.glob(os.path.join(log_dir, "*_result.json"))
    
    if not result_files:
        click.echo("未找到任何执行结果文件")
        return
    
    result_files.sort(key=os.path.getmtime, reverse=True)
    
    click.echo(f"找到 {len(result_files)} 个执行结果（最近 {limit} 个）:")
    click.echo("-" * 80)
    click.echo(f"{'时间':<20} {'流水线名称':<30} {'状态':<10} {'耗时(s)':<8}")
    click.echo("-" * 80)
    
    for rf in result_files[:limit]:
        try:
            with open(rf, 'r', encoding='utf-8') as f:
                data = json.load(f)
                status_color = "green" if data['status'] == 'success' else "red"
                mtime = datetime.fromtimestamp(os.path.getmtime(rf))
                click.echo(
                    f"{mtime.strftime('%Y-%m-%d %H:%M'):<20} "
                    f"{data['pipeline_name']:<30} "
                    f"{click.style(data['status'], fg=status_color):<10} "
                    f"{data.get('duration', 0):.2f}"
                )
        except Exception as e:
            click.echo(f"{os.path.basename(rf)}: 无法读取 - {str(e)}")

if __name__ == "__main__":
    cli()
