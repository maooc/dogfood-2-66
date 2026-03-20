import json
import click
from pathlib import Path
from rich.console import Console
from rich.table import Table
from rich.panel import Panel
from rich.tree import Tree
from datetime import datetime

from .config import ConfigLoader
from .engine import PipelineEngine, ResultManager
from .models import TaskStatus


console = Console()


@click.group()
@click.version_option(version="1.0.0", prog_name="datapipeline-cli")
def main():
    """DataPipeline CLI - A command-line tool for executing local data processing pipelines."""
    pass


@main.command()
@click.argument("config_file", type=click.Path(exists=True))
@click.option("--dry-run", is_flag=True, help="Show execution plan without running tasks")
@click.option("--verbose", "-v", is_flag=True, help="Enable verbose output")
@click.option("--resume", "-r", type=click.Path(exists=True), help="Resume from a previous result file")
def run(config_file: str, dry_run: bool, verbose: bool, resume: str):
    """Execute a pipeline from a YAML configuration file."""
    try:
        config_path = Path(config_file)
        console.print(f"[bold blue]Loading configuration from:[/] {config_path}")
        
        config = ConfigLoader.load(config_path)
        console.print(f"[bold green]Configuration loaded:[/] {config.name} v{config.version}")
        
        errors = ConfigLoader.validate_config(config)
        if errors:
            console.print("[bold red]Configuration validation failed:[/]")
            for error in errors:
                console.print(f"  [red]✗[/] {error}")
            raise click.Abort()
        
        engine = PipelineEngine(config)
        result = engine.run(dry_run=dry_run, resume_from=resume)
        
        console.print()
        console.print(Panel(
            result.get_summary(),
            title="[bold]Pipeline Execution Summary[/]",
            border_style="green" if result.success else "red"
        ))
        
        if verbose:
            table = Table(title="Task Results")
            table.add_column("Task ID", style="cyan")
            table.add_column("Status", style="bold")
            table.add_column("Duration", justify="right")
            table.add_column("Retries", justify="right")
            table.add_column("Output File", style="dim")
            
            for task_id, task_result in result.task_results.items():
                status_style = {
                    TaskStatus.SUCCESS: "green",
                    TaskStatus.FAILED: "red",
                    TaskStatus.SKIPPED: "yellow",
                    TaskStatus.RUNNING: "blue",
                    TaskStatus.PENDING: "white",
                }.get(task_result.status, "white")
                
                duration = f"{task_result.duration_seconds:.2f}s" if task_result.duration_seconds else "N/A"
                output_file = task_result.output_file or "-"
                
                table.add_row(
                    task_id,
                    f"[{status_style}]{task_result.status.value}[/{status_style}]",
                    duration,
                    str(task_result.retries),
                    output_file
                )
            
            console.print(table)
        
        if not result.success:
            raise SystemExit(1)
            
    except FileNotFoundError as e:
        console.print(f"[bold red]Error:[/] {e}")
        raise SystemExit(1)
    except Exception as e:
        console.print(f"[bold red]Unexpected error:[/] {e}")
        raise SystemExit(1)


@main.command("list")
@click.argument("config_file", type=click.Path(exists=True))
@click.option("--format", "-f", type=click.Choice(["table", "tree", "json"]), default="table", help="Output format")
def list_tasks(config_file: str, format: str):
    """List all tasks in a pipeline configuration."""
    try:
        config_path = Path(config_file)
        config = ConfigLoader.load(config_path)
        
        if format == "json":
            tasks_data = []
            for task in config.tasks:
                tasks_data.append({
                    "id": task.id,
                    "name": task.name,
                    "type": task.type.value,
                    "description": task.description,
                    "dependencies": task.dependencies,
                    "enabled": task.enabled,
                })
            console.print_json(data=tasks_data)
            
        elif format == "tree":
            tree = Tree(f"[bold]{config.name}[/] (v{config.version})")
            
            task_map = {task.id: task for task in config.tasks}
            added_tasks = set()
            
            def add_task_to_tree(parent, task_id):
                if task_id in added_tasks:
                    return
                added_tasks.add(task_id)
                
                task = task_map.get(task_id)
                if task:
                    status = "[green]●[/]" if task.enabled else "[red]○[/]"
                    node_text = f"{status} {task.id} ({task.type.value})"
                    if task.description:
                        node_text += f" - {task.description}"
                    
                    node = parent.add(node_text)
                    
                    for dep_id in task.dependencies:
                        add_task_to_tree(node, dep_id)
            
            root_tasks = [task for task in config.tasks if not task.dependencies]
            for task in root_tasks:
                add_task_to_tree(tree, task.id)
            
            for task in config.tasks:
                if task.id not in added_tasks:
                    add_task_to_tree(tree, task.id)
            
            console.print(tree)
            
        else:
            table = Table(title=f"Tasks in {config.name}")
            table.add_column("ID", style="cyan", no_wrap=True)
            table.add_column("Name", style="white")
            table.add_column("Type", style="magenta")
            table.add_column("Dependencies", style="yellow")
            table.add_column("Enabled", style="green")
            
            for task in config.tasks:
                deps = ", ".join(task.dependencies) if task.dependencies else "-"
                enabled = "✓" if task.enabled else "✗"
                table.add_row(
                    task.id,
                    task.name,
                    task.type.value,
                    deps,
                    enabled
                )
            
            console.print(table)
            
    except Exception as e:
        console.print(f"[bold red]Error:[/] {e}")
        raise SystemExit(1)


@main.command()
@click.argument("config_file", type=click.Path(exists=True))
def validate(config_file: str):
    """Validate a pipeline configuration file."""
    try:
        config_path = Path(config_file)
        console.print(f"[bold blue]Validating:[/] {config_path}")
        
        config = ConfigLoader.load(config_path)
        console.print(f"[green]✓[/] YAML syntax valid")
        console.print(f"[green]✓[/] Configuration structure valid")
        
        errors = ConfigLoader.validate_config(config)
        
        if errors:
            console.print("[bold red]Validation failed:[/]")
            for error in errors:
                console.print(f"  [red]✗[/] {error}")
            raise SystemExit(1)
        else:
            console.print("[green]✓[/] No circular dependencies")
            console.print("[green]✓[/] All task dependencies are valid")
            
            if config.variables:
                console.print(f"[green]✓[/] Variables defined: {', '.join(config.variables.keys())}")
            
            console.print()
            console.print(Panel(
                f"Pipeline: {config.name}\n"
                f"Version: {config.version}\n"
                f"Tasks: {len(config.tasks)}\n"
                f"Variables: {len(config.variables)}\n"
                f"Description: {config.description or 'N/A'}",
                title="[bold green]Configuration Valid[/]",
                border_style="green"
            ))
            
    except Exception as e:
        console.print(f"[bold red]Validation error:[/] {e}")
        raise SystemExit(1)


@main.command()
@click.argument("config_file", type=click.Path(exists=True))
@click.option("--task", "-t", help="Specific task ID to retry")
@click.option("--result-file", "-f", type=click.Path(exists=True), help="Specific result file to resume from")
def retry(config_file: str, task: str, result_file: str):
    """Retry failed tasks from a previous pipeline run."""
    try:
        config_path = Path(config_file)
        config = ConfigLoader.load(config_path)
        
        result_manager = ResultManager(config.result_dir, config.name)
        
        if result_file:
            previous_result = result_manager.load(Path(result_file))
        else:
            previous_result = result_manager.get_latest_result()
        
        if not previous_result:
            console.print("[bold red]No previous run found. Run the pipeline first.[/]")
            raise SystemExit(1)
        
        console.print(f"[bold blue]Found previous run:[/] {previous_result.run_id}")
        
        failed_tasks = [
            task_id for task_id, task_result in previous_result.task_results.items()
            if task_result.status == TaskStatus.FAILED
        ]
        
        if not failed_tasks:
            console.print("[bold green]No failed tasks found in the previous run.[/]")
            return
        
        if task:
            if task not in [t.id for t in config.tasks]:
                console.print(f"[bold red]Error:[/] Task '{task}' not found in configuration.")
                raise SystemExit(1)
            if task not in failed_tasks:
                console.print(f"[bold yellow]Warning:[/] Task '{task}' was not marked as failed.")
            failed_tasks = [task]
        
        console.print(f"[bold]Failed tasks to retry:[/] {', '.join(failed_tasks)}")
        
        result_file_path = result_manager.get_result_file()
        engine = PipelineEngine(config)
        result = engine.run(resume_from=str(result_file_path) if result_file else None)
        
        console.print()
        console.print(Panel(
            result.get_summary(),
            title="[bold]Retry Execution Summary[/]",
            border_style="green" if result.success else "red"
        ))
        
        if not result.success:
            raise SystemExit(1)
            
    except Exception as e:
        console.print(f"[bold red]Error:[/] {e}")
        raise SystemExit(1)


@main.command()
@click.argument("config_file", type=click.Path(exists=True))
@click.option("--result-file", "-f", type=click.Path(), help="Specific result file to show")
def status(config_file: str, result_file: str):
    """Show the status of pipeline runs."""
    try:
        config_path = Path(config_file)
        config = ConfigLoader.load(config_path)
        
        result_manager = ResultManager(config.result_dir, config.name)
        
        if result_file:
            result = result_manager.load(Path(result_file))
            if not result:
                console.print(f"[bold red]Result file not found:[/] {result_file}")
                raise SystemExit(1)
        else:
            result = result_manager.get_latest_result()
            if not result:
                console.print("[bold yellow]No runs found yet.[/]")
                return
        
        console.print(Panel(
            f"Pipeline: {result.pipeline_name}\n"
            f"Run ID: {result.run_id}\n"
            f"Status: {'SUCCESS' if result.success else 'FAILED'}\n"
            f"Duration: {result.duration_seconds:.2f}s" if result.duration_seconds else "Duration: N/A\n"
            f"Resumed from: {result.resumed_from or 'N/A'}",
            title="[bold]Latest Run Status[/]",
            border_style="green" if result.success else "red"
        ))
        
        table = Table(title="Task Results")
        table.add_column("Task ID", style="cyan")
        table.add_column("Status", style="bold")
        table.add_column("Duration", justify="right")
        table.add_column("Retries", justify="right")
        
        for task_id, task_result in result.task_results.items():
            status_style = {
                TaskStatus.SUCCESS: "green",
                TaskStatus.FAILED: "red",
                TaskStatus.SKIPPED: "yellow",
                TaskStatus.RUNNING: "blue",
                TaskStatus.PENDING: "white",
            }.get(task_result.status, "white")
            
            duration = f"{task_result.duration_seconds:.2f}s" if task_result.duration_seconds else "N/A"
            
            table.add_row(
                task_id,
                f"[{status_style}]{task_result.status.value}[/{status_style}]",
                duration,
                str(task_result.retries)
            )
        
        console.print(table)
        
        summary_table = Table(title="Summary")
        summary_table.add_column("Metric", style="bold")
        summary_table.add_column("Value", justify="right")
        
        summary_table.add_row("Total Tasks", str(result.total_tasks))
        summary_table.add_row("[green]Successful[/]", str(result.successful_tasks))
        summary_table.add_row("[red]Failed[/]", str(result.failed_tasks))
        summary_table.add_row("[yellow]Skipped[/]", str(result.skipped_tasks))
        
        console.print(summary_table)
        
    except Exception as e:
        console.print(f"[bold red]Error:[/] {e}")
        raise SystemExit(1)


@main.command()
@click.argument("config_file", type=click.Path(exists=True))
def history(config_file: str):
    """Show the history of pipeline runs."""
    try:
        config_path = Path(config_file)
        config = ConfigLoader.load(config_path)
        
        result_dir = Path(config.result_dir)
        if not result_dir.exists():
            console.print("[bold yellow]No runs found yet.[/]")
            return
        
        result_files = sorted(
            result_dir.glob(f"{config.name}_*.json"),
            key=lambda x: x.stat().st_mtime,
            reverse=True
        )
        
        if not result_files:
            console.print("[bold yellow]No runs found yet.[/]")
            return
        
        table = Table(title=f"Run History for {config.name}")
        table.add_column("Run ID", style="cyan")
        table.add_column("Status", style="bold")
        table.add_column("Tasks", justify="right")
        table.add_column("Duration", justify="right")
        table.add_column("Time", style="dim")
        
        for rf in result_files[:10]:
            with open(rf, "r", encoding="utf-8") as f:
                data = json.load(f)
            
            status = "SUCCESS" if data.get("success") else "FAILED"
            status_style = "green" if data.get("success") else "red"
            
            mtime = datetime.fromtimestamp(rf.stat().st_mtime)
            
            table.add_row(
                data.get("run_id", "N/A"),
                f"[{status_style}]{status}[/{status_style}]",
                f"{data.get('successful_tasks', 0)}/{data.get('total_tasks', 0)}",
                f"{data.get('duration_seconds', 0):.2f}s",
                mtime.strftime("%Y-%m-%d %H:%M:%S")
            )
        
        console.print(table)
        
    except Exception as e:
        console.print(f"[bold red]Error:[/] {e}")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
