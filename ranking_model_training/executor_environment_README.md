> 历史参考：本文保留重构前记录。当前目录、配置和上传方式以 STRUCTURE.md 为准。

# 分发 Python 3.11 到 Spark Executor

保持 Notebook 和 Ray 为 3.11，不要求 Executor 原先安装 3.11。
只在 Executor 的专属 `/tmp/recommend_py311_<指纹>/` 目录放置运行环境，
不替换系统 Python，不修改 Spark 集群资源配置。

## 首次只测试环境

同步整个 `ranking_model_training` 后，在 DMS 的 Python 3.11 Notebook 运行：

```python
import sys
sys.path.insert(0, "/Workspace/code/product_recommendation")
from pyspark.sql import SparkSession
from src.tasks.ranking_model_training.executor_environment import run
spark = SparkSession.builder.getOrCreate()
result = run(spark)
print(result["python_exec"])
```

此操作不会训练模型、连接 Ray 或创建 MLflow Run。
不要求你使用终端、安装 Java 编译器或手工上传 JAR。

执行顺序：
1. 验证 Notebook 确为 Linux Conda Python 3.11，且能导入 numpy/pandas/pyarrow。
2. 如缺少 conda-pack，在专属 build_tools 目录安装打包工具，不改原有包。
3. 从当前解释器提取 Python、标准库、原生共享库，打包当前实际使用的依赖版本。
4. conda-pack 预先将运行前缀重定位到 Executor 专属目标目录。
5. Spark addArchive 分发环境；预编译 Java 引导器在 Executor JVM 中复制、实测环境。
6. 核实所有当前已注册 Executor 都返回了 Python 3.11 和匹配的依赖版本。
7. 更新当前 SparkContext 的 pythonExec 为 `./<环境包别名>/bin/spark-python`，再实际启动 Worker 验证。
   启动脚本随 archive 分发，在每个 Executor 首次启动时自动复制环境到固定前缀；
   新增或替换 Executor 也走同一启动流程。并发启动通过目录锁避免复制冲突。
8. 最终出现 `Spark Python Worker 实际启动验证通过` 才代表本次会话可以继续运行训练。

任何环境验证失败，都不会继续训练；若实际 Python Worker 验证失败则恢复原启动路径。
不会把 Python 版本标记伪装成 3.11，也不会让 3.11 代码在 3.13 Worker 上跳过校验。

## 后续自动准备

当前唯一配置文件 `ranking_model_training/config.py` 中
`EXECUTOR_ENV_ENABLED` 默认已为 `True`，此前 DMS 环境实测通过。正常训练入口会在准备训练样本和连接 Ray 之前
准备 Executor 环境。环境包缓存在 Driver 临时目录，可在同一存储生命周期内复用。

需要单独诊断时也可以直接调用本模块的 `run(spark)`；正常训练保持自动准备开启。
分发引导本身不需要启动旧 Python Worker，因此即使旧路径无效也可以尝试。

## 限制与验证范围

Conda 包可搬运，但 Notebook 与 Executor 的系统动态库 ABI 仍需兼容；实际启动和
numpy/pandas/pyarrow 的原生导入检查用于发现 glibc、共享库或权限等问题。
准备阶段实测覆盖当前已注册的 Executor；后续新增节点通过 Spark 本地化的 archive
启动脚本自行准备环境。重启会话后仍需运行入口来注册 archive。新节点系统 ABI 或权限
不同仍可能启动失败，需要以其实际任务日志为准。

需要 Driver 可读取其 Conda 环境和依赖文件、临时磁盘有足够空间；首次缺少打包工具时，
需要能访问 pip 软件源。此模块不会修改 Ray 的环境，也不会要求 Ray 访问 OSS。

此前已在 DMS 实测 Python 3.11 和原生依赖启动成功。本次新增 Executor 自动准备修复
经过本地启动器并发安装、缓存复用和启动参数检查；仍需在 DMS 验证实际动态扩容场景。
