.PHONY: install test clean lint format help

help:
	@echo "DataPipeline CLI - 可用命令:"
	@echo "  make install    - 安装依赖"
	@echo "  make test       - 运行测试"
	@echo "  make clean      - 清理临时文件"
	@echo "  make example    - 运行示例"
	@echo "  make lint       - 代码检查"

install:
	pip install -e .

test:
	pytest tests/ -v

clean:
	rm -rf build/ dist/ *.egg-info
	rm -rf .pytest_cache .coverage
	find . -type d -name __pycache__ -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete

example:
	datapipeline validate examples/basic_pipeline.yaml
	datapipeline list examples/basic_pipeline.yaml

dev-install:
	pip install -e ".[dev]"

lint:
	python -m flake8 datapipeline_cli/ --max-line-length=120

format:
	python -m black datapipeline_cli/ tests/
