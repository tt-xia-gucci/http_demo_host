> 历史参考：本文保留重构前记录。当前目录、配置和上传方式以 STRUCTURE.md 为准。

# DMS 模型训练

代码规范参考提供的 DMS 模板：使用 `src.tasks...` 导入，task 编排 subtask，执行入口为 Python 文件和 `run()` 函数。

## 上传与入口

HP 默认 `HP_SAMPLE_ENGINE="spark_sql"`：使用原生 Spark 聚合并存表，不执行
`applyInPandas`、Executor Python 环境打包或探测。PDP 保留现有路径。
`EXECUTOR_ENV_ENABLED=True` 仍为 PDP/旧 pandas 路径准备环境。
HP 计算期间通过 `HP_SQL_OPTIONS` 关闭静态和 AQE 自动广播关联，避免 Driver 收集宽表时
内存不足；执行完成或失败后均恢复原 SQL 参数。此设置不改变心跳或集群资源配置。

通过 Git 同步整个 `src/tasks/ranking_model_training`，包括文件删除和目录移动。
DMS 路径：`/Workspace/code/product_recommendation/src/tasks/ranking_model_training/__init__.py`。
旧 `train_stage.ipynb`、`init.py`、`_runtime`、`legacy` 及旧根目录功能脚本已移除；不要再运行旧 Notebook。
同步后重启 DMS 会话，确保 Spark 在 Ray 之前启动。

```bash
python /Workspace/code/product_recommendation/src/tasks/ranking_model_training/__init__.py --kind hp --run_date 20261118
python /Workspace/code/product_recommendation/src/tasks/ranking_model_training/__init__.py --kind pdp_existing --run_date 20261118 --model_date 20261118
python /Workspace/code/product_recommendation/src/tasks/ranking_model_training/__init__.py --kind pdp_new --run_date 20261118 --model_date 20261118
```

DMS Python 任务可直接运行此 `.py` 文件；run_params 支持 `kind`、`run_date`、`model_date`。
日期支持 `yyyyMMdd` 和 `yyyy-MM-dd`。当前直接执行入口的默认测试参数是
`kind="hp"`、`run_date=model_date="20261108"`；命令行同名参数可覆盖。
调用 `run()` 时未传日期则使用当天。
也可在项目根目录执行：

```python
from src.tasks.ranking_model_training import run
result = run(spark=spark, kind="hp", run_date="20261118")
```

每次只训练一个模型。默认 `config.DEFAULT_MODEL_KIND="hp"`。
兼容旧参数 `client_group="existing"/"new"`；与 `kind` 同时传入时必须一致。
模板 pipeline 可通过 `src.tasks.ranking_model_training.execute(spark=..., ...)` 调用。

## 配置

唯一配置文件是本目录 `config.py`，不再使用 `_runtime/config.py`。
表库、表名、Ray 地址、GPU 数、依赖、传输块大小、OSS 路径、MLflow 实验/注册名、
训练轮数、分组数、网络参数和特征列定义都在这里。
环境变量兼容读取也仅保留在该文件中；旧会话中的同名环境变量会覆盖对应默认值。
本次工作目录由 `config.PATHS` 统一提供，退出任务后恢复并清理；不依赖 `/Workspace/data`。

## 目录职责

| 目录/文件 | 职责 |
| --- | --- |
| `__init__.py` | 唯一入口，可直接执行；提供 `run()` 和模板兼容的 `execute()` |
| `steps.py` | 样本准备、训练、导出、注册的执行顺序 |
| `config.py` | 唯一配置入口 |
| `help.py` | 日期规范化、Spark 代码包分发、临时工作目录 |
| `training_io/` | 从现有特征表生成历史锚点、正负例和矩阵，并进行列校验 |
| `hp_sample_preparation/` | HP 原生 Spark 聚合、输入快照、样本表及批次恢复 |
| `model_training/` | DNN 与 Wide & Deep 的函数化训练实现 |
| `gpu_training/` | Ray GPU 调度、分块文件传输、GPU 子进程 |
| `model_tracking/` | MLflow Run、逐轮指标、模型注册 |
| `model_export/` | 导出模型和 manifest 到 OSS |

PDP/旧 pandas 路径的 Spark 分发只包含当前 task 的 Python 文件，ZIP 内保留 `src/tasks/ranking_model_training/...`。
代码包保存在 `SPARK_CODE_CACHE_DIR`，函数返回或任务失败后不删除，以供新 Executor 下载。
Spark 会话仍运行时不得清理该目录。HP 原生路径不调用 addPyFile，Ray 使用独立的代码传输。
升级此修复后须重新启动 DMS 会话，以清除之前登记但文件已删除的 ZIP 引用。
Driver、Spark Executor、Ray Worker 使用相同包名；不再伪造 `tasks` 包或添加多个子目录到 sys.path。
模板未包含专门的 addPyFile 实现，此处用 Spark 的 addPyFile 发送保留标准包层级的 ZIP。
不在代码中设置集群资源配置，不在导入时创建 SparkSession。

## HP 分阶段运行与样本表

所有参数都在 `config.py`。`HP_TRAINING_DB` 默认使用 `SNAPSHOT_DB`，需要该库的建表权限；
不需要手工创建表；每天覆盖同名训练中间表，不覆盖原始特征表。

首次建议只准备数据：

```python
HP_SAMPLE_ENGINE = "spark_sql"
TRAIN_STAGE = "prepare"
HP_REUSE_BATCH_ID = ""
```

仍执行同一个 `__init__.py`。本阶段不连接 Ray、不创建模型登记；日志出现
`样本校验完成，batch_id=...` 后，将批次 ID 复制到配置：

```python
TRAIN_STAGE = "train"
HP_REUSE_BATCH_ID = "20261108_日志中的实际UUID"
```

再次执行入口即可从已校验样本导出分片，交给 Ray 训练。
日期须保持相同；代码指纹和 Spark 会话时区必须与准备样本时一致。
不完整批次、错误日期、旧代码生成的批次会明确拒绝使用。固定表只保留最新批次，覆盖后不能再复用旧 batch_id。
`TRAIN_STAGE="all"` 为完整流程；`HP_REUSE_BATCH_ID=""` 表示新建独立批次。
`HP_SAMPLE_ENGINE="pandas"` 可使用旧算法做对照；此路径和 PDP 仅支持 `TRAIN_STAGE="all"`。

使用以下四个固定 HP 表名，每次准备数据全量覆盖；日期、batch_id 和完成状态保存在 training_dataset_history 中，不放在表名中：

| 表名 | 内容 |
| --- | --- |
| `training_hp_input` | 本批使用的窄交易输入快照 |
| `training_hp_labels` | 已按库存和商品表过滤的模型输出商品集合 |
| `training_hp_features` | 每位训练用户的历史特征和下一单商品 |
| `training_hp_samples` | 用户特征和最终正标签数组 |

表名、库和 Parquet 存储格式由配置控制；保持稀疏 map/array，不展开数千个物理列。
输入表没有日期字段时仍读取当前数据，指定过去的日期不会恢复过去的数据；同一次准备中
各源表分别物化，要求上游写入已经完成，不保证跨表的原子历史快照。
每次生成前向历史表追加 preparing，校验通过追加 ready，失败追加 failed；复用时校验代码、日期、状态和时区。
HP 不再读取 product_hot_tags 或生成 training_hp_tags；PDP 的共享 training_pdp_tags 保留。
同一套固定表只能串行准备和读取，不能同时运行两个覆盖任务。
固定表使用外部 Parquet LOCATION：先在 `HP_TRAINING_DATA_URI` 下写完新数据，
再替换同名表的元数据，避免 DMS 保留托管表目录导致 LOCATION_ALREADY_EXISTS。
写数据失败不会先删除旧表；元数据替换的 DROP/CREATE 之间存在短暂不可用窗口，必须串行使用。
表名没有日期/UUID 后缀；底层每次写入使用独立 OSS 目录，旧文件不自动删除，需配置保留周期。
之前已经生成的日期/UUID 后缀表不会被自动删除；新代码不再读写这些旧表。

本地已用 Spark 3.5.1 对比旧算法及检查无 Python UDF；DMS 建表、全量耗时和集群稳定性
仍需在实际环境验证。原生计算不能保证修复底层心跳或资源调度故障。

## 心跳故障：首次心跳的随机延迟

Apache Spark 3.5.1 的 Heartbeater.start 源码中，首次心跳延迟是：

```text
initialDelay = intervalMs + (math.random * intervalMs).asInstanceOf[Int]
```

若实际 `spark.executor.heartbeatInterval=1100s`，首次心跳可能等到约 1100～2200 秒；
若失联超时为 1300 秒，就存在首次心跳尚未发送便被 Driver 删除的随机风险。
用户提供的多次日志均在注册约 22 分钟后超时，与此机制高度吻合，不能归因于数据量大。
这是根据官方实现和现场日志得到的解释；DMS 定制构建是否修改该实现仍需实际核对。

源码：https://github.com/apache/spark/blob/v3.5.1/core/src/main/scala/org/apache/spark/Heartbeater.scala

当前代码按用户要求不覆盖心跳参数，也不添加强制启动检查。样本提速和持久化不能修复
该启动配置风险。生产环境仍应在真正的 Spark 启动参数中将心跳间隔设为合理短值
（官方默认 10 秒），并确认最终 Environment 参数；只改 Python config 而实际仍是 1100 秒无效。
本次新建的 HP 批次表使训练失败后可复用已校验样本，避免重复计算，但不保证集群不再失联。

## 执行流程与成功标识

1. 分发 Spark 代码包。
2. 检查 Ray GPU 与训练依赖。
3. `训练输入已生成`：Spark 样本和矩阵已准备完成。
4. Ray Client 按 4 MiB 分块发送样本并校验大小、SHA-256。
5. Ray GPU 执行所选模型；完成后返回模型和日志，再次校验传输。
6. Notebook/Driver 导出 `model.keras`、`manifest.json`，记录 MLflow 指标并注册模型。
7. `训练完成`：返回 OSS URI、MLflow 模型 URI 和 Run ID。

Ray Worker 无需 OSS 凭证、OSS SDK 或共享挂载。最终 OSS 导出和 MLflow 访问仍需要 Driver 已有权限。
默认最终模型目录仍是 `oss://dsplatform-dev/data/workspace/product_recommendation/training/models/<kind>/<date>/`。
MLflow 的 artifact 存储位置仍由 Tracking 服务管理。

本地测试验证调度、打包、传输、参数与文件契约，使用模拟 GPU/Keras；真实 ADB、GPU、OSS 和 MLflow 全链路需在 DMS 验证。

## Spark Executor 为 3.13 时的 Python 3.11 分发

新增 `executor_environment/` 子任务。先按该目录 README 只测试环境分发，不启动训练。
成功后设置本任务 `config.EXECUTOR_ENV_ENABLED=True`，正常训练前会自动准备环境。
所有新增路径、依赖、超时参数仍集中在本任务 `config.py`。

## 子任务文件命名规范

任务根目录的 Python 文件仅有 `__init__.py`、`steps.py`、`config.py`、`help.py`。
每个下一级子任务目录的 Python 文件仅有 `__init__.py`、`steps.py`。
通用的代码打包、文件传输和目录上下文函数统一在根目录 `help.py`；子任务专用函数放在自己的 `steps.py`。

此次为整体目录重构，请完整同步 ranking_model_training，包括删除旧功能脚本，不能只覆盖之前五个文件。
已合并并删除：根目录 helper.py；training_io 中的 helper.py、sample_builders.py、hp_shards.py；
model_training 中的 dnn.py、wide_deep.py、hp_dataset.py；executor_environment 中的 bootstrap.py、packing.py、launcher.py；
gpu_training 中的 transfer.py、worker.py。Git 提交时需包含删除记录，DMS pull 后再重启会话运行。
保留 DMS 的实际配置值，尤其 EXECUTOR_ENV_ENABLED=True、Ray 地址和 OSS 路径。

## 补登记现有模型

当前 Ray 为 TensorFlow 2.15.1 / Keras 2.15.0，Notebook 为 Keras 3。模型登记使用
MLflow PyFunc 文件封装，保留原始 .keras 和 manifest，不在登记进程里重新加载模型。
对应依赖由 config.MODEL_REGISTRATION_REQUIREMENTS 指定，登记时校验 .keras 元数据中的 Keras 版本。
登记不会升级 Notebook 或 Ray 的包。未来用 MLflow 加载时使用 mlflow.pyfunc.load_model，
推理进程必须事先使用所记录的兼容依赖；load_model 本身不会自动安装环境。
OSS 的 model.keras 和原有 Spark 推理路径不变。

补登记调用 model_tracking.steps.register_from_oss(spark, kind, model_date, run_id)，
从 config.MODEL_OSS_PREFIX/<kind>/<model_date>/ 取回 model.keras 和 manifest.json，
不依赖已清理的 Notebook 临时目录，不生成样本、不调用 Ray、不重新训练。
传入原训练 Run ID 会沿用原指标和参数；成功补登记后该 Run 可结束为 FINISHED。
重复执行可能在 Registry 中创建新版本。
