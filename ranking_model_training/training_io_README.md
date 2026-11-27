> 历史参考：本文保留重构前记录。当前目录、配置和上传方式以 STRUCTURE.md 为准。

# 训练输入适配层

HP 默认委托 `hp_sample_preparation` 使用 Spark 原生窗口、聚合计算，并保存每批输入、
特征、样本和完成标记表。计算历史之前先选择有下一单标签的用户和历史截止订单，
不为无训练标签的用户构造特征；HP 不计算 PDP 特征，也不启动 Executor Python。
下游仍输出 `hp_sparse_json_v1`，DNN、Ray、OSS 和 MLflow 接口不变。
`TRAIN_STAGE=prepare/train/all` 和 `HP_REUSE_BATCH_ID` 支持独立准备及复用训练；
具体配置和表结构见任务根目录的 DMS_UPLOAD.md。PDP 的现有流程保持不变。

`steps.py` 从工作表 `feature_trade_no_beauty` 按用户和订单时间重建历史锚点。DNN 与老客 Wide & Deep 使用下一单标签，新客 Wide & Deep 使用用户第一单标签。热门负例按目标订单前 30 天的商品购买次数加权、每个正例抽一个不重复的负例。`steps.py` 输出首页稀疏训练分片以及 Wide & Deep 的 100 组输入。训练入口 __init__.py 在执行函数化 Keras 训练前调用 `training_io.run`。

- `write_hp_inputs(features, next_order_items, recall_items, ...)` 要求 `features` 每位训练用户一行，列为 `cust_id` 和旧版数值特征；`next_order_items` 为下一单商品长表 `cust_id, smc`；`recall_items` 为当次模型的标签商品集合 `smc`。它输出 `matrix/hp_shards/` 下的 gzip JSON 分片和 manifest，保留 `train_cols.pkl` 和 `merged_recall_result.pkl`；每行同时包含同一用户的特征 map 和正标签商品数组，不再将完整矩阵 toPandas。
- `write_pdp_inputs(samples, kind, model_date, ...)` 要求 `samples` 包含 `cust_id, label, wide_features, deep_features`；后两个字段是 `map<string,double>`。它按 `cust_id` 最后两位分 100 组，先将中间结果写到 OSS，再逐组写出原模型 `generator()` 读取的宽层、深层及标签 pickle 和列清单。

当前输入都在 `product_recommendation_dev`：`feature_trade_no_beauty`、`product_hot_tags`、`feature_product_pdp`；首页还读取 `recall_user_cf`、`recall_item_cf`、`recall_nearest`、`recall_popular_products`、`has_inventory_smc`、`feature_product_hp`。首页四张召回表共用 `scene, recall_type, key_type, key_value, smc, rank, score, dt` 结构；训练按 `snapshot_date` 筛选 `dt` 分区，再取 `scene='HP'` 的 `smc`，`dt` 不作为模型特征。`has_inventory_smc` 只有 `smc`，作为首页商品合格集。商品表中的 HP `SMC`、PDP `smc` 会统一为 `smc`；PDP 的 `department`、`tag_list_for_output` 转为训练需要的 `department_description`、`top_tag_list`。其他输入表若有 `dt` 或 `run_date` 也按 `snapshot_date` 筛选；没有日期列时读取整张最新快照。`model_date` 是样本截止日期，`snapshot_date` 是输入快照日期，Notebook 默认用 `run_date` 作为快照日期。Wide & Deep 的 Spark 中间结果写入 `RECOMMEND_TRAIN_STAGING_URI=oss://...`，再逐组复制到 Notebook 本地训练目录。训练与 Spark worker 需要 pandas、PyArrow。

该构造复现旧脚本的样本选择与 100 组规则；旧代码没有固定随机种子，迁移后的热销负例抽样使用固定种子 42，保证同一数据重跑得到稳定结果。仍需在 DMS 用实际 ADB 表验证字段、训练样本量、模型输入维度和执行资源。

DNN 旧脚本同时包含训练后的旧分组预测。训练入口 __init__.py 设置 `RECOMMEND_SKIP_LEGACY_PREDICT=1`，由现有 Spark `hp_predict` 阶段执行每日预测。

## 首页大矩阵的传输与训练

Spark 先把 `cust_id/hp_features/label_items` 写入 `config.TRAIN_STAGING_URI/hp_shards/<唯一编号>/`，
再通过 Hadoop 文件接口将压缩分片复制到 Notebook 本地磁盘。这里只收集特征名称和商品标签名称，
不收集全量用户训练行。OSS 暂存快照保留，便于排查本次输入；每次运行使用独立目录。

现有 Ray 分块文件传输会携带这些分片，无需 Ray 安装 OSS SDK 或 PyArrow。
Ray 顺序解压、解析分片，把特征和标签写入 float32 磁盘映射数组；训练用户按旧版 cust_id
排序后随机划分 1% 验证集，Keras 每批读取 32 个用户，包含最后不足 32 个用户的一批。
两个历史特征排除规则保持不变，模型结构、损失函数、epoch 数保持不变。
按批洗牌仍为随机，训练权重不保证逐位重复。

`config.HP_SHARD_ROWS` 控制 Spark 每个文件的最大用户数；`config.DNN_BATCH_SIZE` 控制训练批大小。
Notebook 需要存放压缩分片的临时磁盘；Ray 临时磁盘还需要容纳解压后的两个 float32 矩阵，
主要大小为 `用户数 × (实际特征数 + 商品标签数) × 4` 字节。分片传输沿用原来的 SHA256 校验。
旧 `.pkl.gz` 矩阵仍可由 DNN 读取，但新的 Spark 样本准备流程使用分片格式。

## PDP 全量准备阶段

PDP 调用订单锚点函数时使用 `include_hp=False`，不计算 HP 专用大字典，只传输 PDP 规则实际读取的列。
按 cust_id 显式 repartition（`config.PDP_ANCHOR_PARTITIONS=64`），同一用户完整历史不会拆开。
不修改 Spark 集群资源配置、心跳超时配置、样本截止时间或负采样权重规则。

每次运行创建独立目录 `TRAIN_STAGING_URI/pdp_preparation/<kind>/<model_date>/<唯一编号>/`，
依次写入 anchors、negative、candidates、samples 四个 Parquet 阶段结果。
后续校验和生成100组文件从已经落盘的数据读取，避免一串 count 或多次关联反复触发 grouped Pandas。
先完整写出订单锚点，再检查样本存在性，避免在未物化的 Python 分组计算上用 limit(1) 提前结束任务。
`PDP_INTERMEDIATE_ROWS_PER_FILE=2000` 限制每个中间文件行数。中间目录会保留用于排查；
这是本次运行的物化复用，不会在下一次运行时自动恢复失败任务。

旧 Keras 按用户ID末两位读取100组训练文件的契约保持不变；正例、负例、商品关联及每组导出都有阶段日志。
负采样仍使用原有种子和此前30天购买频次加权规则，但分区改变后随机选中的具体负例不保证逐条相同。
