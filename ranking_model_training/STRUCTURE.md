# 训练代码目录结构

根目录仅保留 __init__.py、helps.py、multilabel_model、wide_and_deep_model。
Python 包入口使用 __init__.py。根 helps.py 保存统一配置、公共基础设施和编排；
PDP 新老客共用逻辑放 wide_and_deep_model/helps.py。
模型分支均由 prepare_training_dataset、model_train 和 __init__.py 组成；
prepare_training_dataset/model_train 中仅有 __init__.py 和 steps.py。

直接运行根 __init__.py；kind 保留 hp/pdp_existing/pdp_new。
修改配置请编辑根 helps.py。DMS 上传时必须替换整个旧目录，避免旧文件残留。
结构调整导致样本代码指纹变化，第一次使用应清空复用批次重新准备数据。
历史文档保存在本目录，文档中的旧路径仅作迁移参考。


## DMS 更新

本次必须整体替换 src/tasks/ranking_model_training，不可只覆盖同名文件而残留旧目录。
上传后重启 Notebook 会话，入口仍为根 __init__.py，kind仍为hp/pdp_existing/pdp_new。
配置从旧config.py迁至根helps.py。第一次执行将HP_REUSE_BATCH_ID、PDP_REUSE_BATCH_ID留空，
因为准备代码路径与指纹变化。样本表名、OSS模型目录和MLflow注册名未更改。
恢复独立模型注册的入口改为根helps.py中的register_from_oss。

## 检查范围

离线检查覆盖HP磁盘批次、PDP输入接口、负采样不足排除、快照复用检查、
新目录分支路由、代码包独立导入、Ray子进程分块收发与校验、MLflow登记接口。
本机无Spark/Java运行环境的原生Spark测试跳过；Windows Git Bash DLL初始化失败的测试跳过。
未在DMS执行真实全量训练或修改数据库。
