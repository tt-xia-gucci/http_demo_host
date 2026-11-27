> 历史参考：本文保留重构前记录。当前目录、配置和上传方式以 STRUCTURE.md 为准。

# 旧版训练输入契约

HP 默认由 `hp_sample_preparation` 用 Spark 原生聚合生成等价特征，保存输入、标签、
训练用户特征、最终样本和完成标记表。`TRAIN_STAGE=prepare/train/all` 可拆分样本准备
和训练，`HP_REUSE_BATCH_ID` 指定已校验批次。HP 不再调用 Executor Pandas UDF 或打包
Python 环境；PDP 和 Keras 网络保持原实现。配置与恢复步骤见 DMS_UPLOAD.md。
这六张表使用固定表名，每次准备数据全量覆盖，只能复用当前最新的成功批次。

训练模型的网络结构保留在 `model_training/`。训练输入表均从 `config.SNAPSHOT_DB` 读取，默认库为 `product_recommendation_dev`。

`training_io/steps.py` 从 `feature_trade_no_beauty` 重建逐订单历史锚点、下一单标签、Wide & Deep 的正负例；`training_io/steps.py` 把 Spark 监督样本写成旧 Keras 矩阵文件。`user_history_features` 是当前预测特征，不能直接作为下一单监督训练样本。DMS 实际数据及模型文件尚未验证。

## 首页 DNN

旧入口依次使用 `3_feature_engineering/hp/make_history_order.add_feature.history_sum_and_last_order.py`、`4_train_and_predict/hp_2_ranking/generate_train_test.history_sum_and_last_order.add_feature.no_beauty.py`、`prepare_keras_multilabel_matrix.py`、`keras_multilabel_recall.py`。

订单锚点是 `cust_id`, `code`, `create_time`。每单的商品和其他类别值汇总为 `*_list`；`history_*` 累计到**当前订单**。存在下一单时，`create_time_NEXT` 与 `SMC_list_NEXT` 作为训练标签；不存在下一单时作为预测样本。训练列从 `train_cols.pkl` 读取，模型输出商品的顺序与 `merged_recall_result.pkl` 完全一致。`keras_multilabel_recall.py` 在训练前还会去掉列名含 `rolling_30days` 或 `major_festival` 的列。

类别特征包括商品的 `trade_source`, `category`, `color`, `department_description`, `sub_department`, `department_group`, `class_group`, `class`, `sub_class_group`, `sub_class`, `function`, `line`, `top_material`, `typology`, `season`, `year`, `is_workday`, `is_holiday`, `province_when_purchase`, `city_when_purchase`，以及用户的 `source`, `receive_mail`, `province`, `city`, `birthmonth`, `gender`, `ifbirthmonth`, `ifbirthnextmonth`, `is_major_festivals`。旧脚本还从 `top_tags_inverse_dict.tsv` 动态扩展 `tag_*` 列。

## 详情页 Wide & Deep

老客由 `3_feature_engineering/pdp_for_training/` 生成“历史订单 → 下一单”样本；新客由 `3_feature_engineering/pdp_new_client_for_training/` 取每位用户的第一单作样本，不带购买历史。目标订单商品展开为正例 `label=1`；负例从目标订单之前 30 天的热门商品中，排除本单购买商品后按购买次数加权抽样，`label=0`。每个购买商品对应一个负例（`sample_n=1`）。基础时间窗口从 2020-01-01 至本次模型日。

深层输入使用 `history_category/color/department_description/sub_department`、用户类别、历史交易类别以及候选商品的 `category_NEXT`, `color_NEXT`, `department_description_NEXT`, `sub_department_NEXT`。宽层输入为历史部门 × 候选部门、历史子部门 × 候选子部门、性别 × 候选部门三个交叉项。老客和新客各自保存 `train_cols.deep.*.pkl` 与 `train_cols.wide.*.pkl`，推理必须严格沿用列顺序。

训练入口 从 `feature_trade_no_beauty`、`product_hot_tags` 和 `feature_product_pdp` 重建上述样本和列文件，随后调用 `model_training` 中的 Keras 训练函数。首页还读取 `recall_user_cf`、`recall_item_cf`、`recall_nearest`、`recall_popular_products`、`has_inventory_smc`、`feature_product_hp`；所有输入表有 `dt` 或 `run_date` 时按执行日期筛选，没有日期列时读取当前全表快照，热门召回只取 `recall_popular_products` 的 HP 行。其余输入表没有日期列时读取整张最新快照；有 `dt` 或 `run_date` 时按执行日期筛选。正式运行仍需在 DMS 对照实际 ADB 表验证字段、样本量和模型输入维度；Wide & Deep 暂存目录须配置为可写的 OSS 路径。

## DMS Python 入口与 Ray GPU

`__init__.py` 默认用 Ray 运行首页 DNN、PDP 老客或新客 Wide & Deep 的既有 Keras 脚本。DMS Spark 准备样本，Ray Worker 执行训练，DMS 再导出产物并注册到 MLflow。

- Ray 默认地址、训练后端及运行时依赖定义在本目录 `config.py`，同名环境变量可覆盖。`config.RAY_ADDRESS` 使用 Ray Client 地址，形如 `ray://<head-host>:10001`。Notebook 与集群需要兼容的 Ray、Python 版本。`http://<head-host>:8265` 是 Dashboard / Jobs API 地址。
- DMS 与 Ray GPU Worker 通过 Ray Client 分块传输 ZIP 文件（每块 4 MiB），校验大小和 SHA-256。Worker 无需 OSS SDK、凭证或共享挂载；Notebook 负责最终 OSS 导出和 MLflow 注册。
- Worker 环境须可使用 TensorFlow GPU，并能导入 Keras、pandas、NumPy、scikit-learn、tqdm、matplotlib。Notebook 需要保留 TensorFlow/Keras，用于加载已训练的模型并记录到 MLflow。两边使用兼容的 Keras、pandas 和 NumPy 版本以读写模型及训练矩阵。
- Notebook 每次在计算样本前先检查 Ray GPU 和训练依赖。ZIP 仅保存在两端临时目录，不再写入 OSS 交换路径；上下文退出后清理目录、释放 Actor 和 GPU。设置 `config.TRAIN_BACKEND="local"` 可用 Notebook 本地训练方式。

## MLflow 与模型产物

`__init__.py` 在样本准备前创建 MLflow Run；训练完成后记录样本参数、CSVLogger 的逐轮指标、模型元数据，并注册 Keras 模型。在 `config.MLFLOW_TRACKING_URI` 中配置 DMS 的远程 Tracking 服务；实验名可用 `config.MLFLOW_EXPERIMENT` 配置，默认 `gucci_recommendation_training`。三个注册模型名可分别用 `config.MODEL_REGISTRY_NAMES` 配置。

模型保存为 `.keras` 文件。为了兼容当前 Spark 推理代码，训练后仍会将 `model.keras` 与 `manifest.json` 导出到 `config.MODEL_OSS_PREFIX/<hp|pdp_existing|pdp_new>/<日期>/`。推理的 `RECOMMEND_*_MODEL_URI` 应指向相应的 `model.keras`；MLflow 注册模型和 OSS 推理文件均来自同一次训练。

## 首页训练输入的分片格式

为避免 Driver Java heap OOM，当前首页输入改为 `data/matrix/hp_shards/manifest.json`
和 gzip JSON 分片，保存用户特征 map 与下一单正标签商品数组。Spark 不再收集完整数值矩阵。
Ray 在本地磁盘构建映射数组并按批训练。训练列和输出商品顺序仍分别由 `train_cols.pkl`
和 `merged_recall_result.pkl` 管理；最终模型和 manifest 的导出格式不变。
细节见 `training_io/README.md`。


## 2026-11-23：历史快照与 PDP 落表

固定表只展示最新批次。新增 `product_recommendation_dev.training_dataset_history`，
追加 preparing / ready / failed 事件（HP 失败可能停留 preparing），记录 kind、batch_id、
model_date、snapshot_date、代码 SHA256、行数、时区和 locations_json。
locations_json 保存每张表对应的不可变 OSS 数据目录；追溯请按这些目录读 Parquet，
不要用当前固定表冒充历史数据。只复用状态 ready 且日期、代码、时区一致的批次。
本次变更前的批次没有历史记录，不自动补造；不能直接通过新历史机制复用。
这是数据版本追溯，不是完整训练运行审计，也不支持自动执行任意旧版代码。

HP 保留原来的六张固定表及原生 Spark 算法。PDP 分别使用：
`training_pdp_existing_{input,tags,products,anchors,samples,ready}` 和
`training_pdp_new_{input,tags,products,anchors,samples,ready}`。
PDP 保留 grouped Pandas 订单特征、30 天热销负采样、Wide/Deep 特征和 100 组文件接口；
此次并未改成全原生 Spark，仍需 Executor Python 3.11。
源输入、标签、商品、订单锚点和最终正负样本分别落表，负采样中间结果也保留在 OSS。
PDP ready 前校验字段、非空正样本、正负数量相等和 100 组完整性。

`TRAIN_STAGE=all` 默认全流程；`prepare` 只准备并校验；`train` 使用
HP_REUSE_BATCH_ID 或 PDP_REUSE_BATCH_ID 指定历史成功批次。
PDP rows 是用户-订单-候选商品样本数，不是去重用户数。
并行准备会争抢固定展示表，因此任务应串行；历史 OSS 快照禁止随意清理。
保留策略/自动清理暂未实现，历史数据会持续占用 OSS。


### PDP 负例候选不足处理

PDP_NEGATIVE_SHORTAGE_POLICY=exclude：整笔排除无法取得足量不重复负例的订单锚点，
同时删除该锚点对应的所有正负例，保留其历史交易供其他订单统计。
审计位于 staging/pdp_preparation/<kind>/<batch_id>/excluded_anchors，
包含用户、订单、时间、需求负例数、实际负例数及原因。不新增数据库表。
fail 则写审计后终止。不会放宽30天窗口、引入未来商品或改为重复抽样。
修改策略后代码指纹变化，须重新准备数据，不复用旧失败批次。
此处理不修复上游会员重复造成的交易放大。
