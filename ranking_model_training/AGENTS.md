# 当前训练目录约定

- 用户指定的结构优先：根目录仅 __init__.py、helps.py、multilabel_model、wide_and_deep_model。
- Python 包入口统一 __init__.py；准备/训练子目录仅 __init__.py、steps.py。
- HP/PDP 公共函数和配置放根 helps.py；PDP 新老客共用代码放 wide_and_deep_model/helps.py。
- 仅修改正式仓库，不修改工作区外置 versions 目录。
- 默认 EXECUTOR_ENV_ENABLED=True；原生 Spark HP 跳过分发，PDP 保留环境准备。
- 调整结构必须同步导入、代码分发、Ray子进程和回归测试。
