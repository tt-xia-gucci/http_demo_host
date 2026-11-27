# 会员字段与离线 IP 解析部署

## 输出与依赖

`feature_member` 新增 `birthday`（沿用既有生日范围清洗后的 timestamp）、
`cust_register_time`（timestamp）、`ip`（最新 login IP）。无效生日保留为 NULL，不删除会员行。

`feature_trade`、`feature_trade_no_beauty` 只关联一次 `feature_member`，不再关联原始
`member` 或重新关联 login IP。按下单时间计算 age、age_group、生日月及注册天数。
原始 member 中没有被保留到 feature_member 的附带字段不再进入交易特征。
交易仍从 baozun_ip_merged 的 Transaction 分支取得购买 IP。
feature_member.cust_id 重复或缺少新字段时会中止，避免订单行数被放大。

## IP 契约

- 优先 ip2region；只在 province 或 city 缺失时使用 QQWry 补缺，不覆盖已有结果。
- QQWry 只识别固定转换库中明确的中国省/地市层级，运营商、机构、区县及不明确海外文本不冒充城市。
- 与已有省市冲突的纯真结果不混用。省份相同才补城市；已有城市时须能核对纯真城市才补省份。
- 空IP、非法地址、非公网地址返回空值；依赖/数据库错误直接失败，不静默生成整表空城市。
- 输出 city 保留地址库名称；city_tier 查字典时仅去掉城市名结尾的“市”。

## Driver 与 Executor

自动安装 py-ip2region==3.0.6、qqwry-py3==1.2.1 到独立目录，不升级 Notebook 原依赖。
复用已安装的固定版本，包源码打成内容哈希命名的zip，经 addPyFile 分发。
三份地址库由 addFile 分发，Executor 通过 SparkFiles 查找，每个Python Worker惰性缓存读取器。
写表前 Driver 和实际调度到的 Python Workers 会做一次真实查询；新 Executor 仍使用同样资源。
代码包也按内容哈希命名，避免同名zip被Spark缓存。部署后使用新的Spark会话，避免旧Python模块缓存。

默认地址库目录：`/Workspace/code/product_recommendation/ip_geo_test/databases/`。
必须复制测试通过的三份文件，无需再次从公网下载：

| 文件 | SHA256 |
|---|---|
| ip2region_v4.xdb | 4ed5d3398f0a72346a6cec780c57601bb6977fa4f29e9682cd60a66e3478c542 |
| ip2region_v6.xdb | 1f0be1ffbbc3e4eeef10f354e01355f22f57ec649a496a17fd602539f3d384c1 |
| qqwry.dat (2026-11-18) | 694e557e7bfa7807683c220f45c825343527cb206208d5961c9df9fdd53f851b |

也可在首次导入任务之前设置 IP_GEO_DB_DIR，或分别设置 IP_GEO_V4_SOURCE、
IP_GEO_V6_SOURCE、IP_GEO_QQWRY_SOURCE 为本地绝对路径或 OSS URI。
OSS 读取使用 Spark 现有 Hadoop 权限；不改变 Spark/OSS 配置。
如更换数据版本，须同时更新 IP_GEO_V4_SHA256 / IP_GEO_V6_SHA256 / IP_GEO_QQWRY_SHA256。
生产建议复制固定版本到组织OSS存储后通过上述环境变量引用，并保存版本记录。

## 执行顺序

1. 同步 common_features 中本次修改和新增的文件。
2. 确认三份地址库在新会话可访问的路径，或指定已有OSS路径。
3. 新会话加载修改后的代码，先执行 member_features，验证新增列和city/city_tier。
4. 再执行 transaction_features；它会同时重建 feature_trade 和 feature_trade_no_beauty。
5. 下游召回、训练使用新特征时再按依赖顺序运行；已有模型不会自动重训。

```python
run_step('common_features.member_features')
run_step('common_features.transaction_features')
```

纯Python回归：`python -B -m unittest src.tests.tasks.test_common_feature_member_ip -v`。
本地无PySpark时真实Spark生日/线级测试会跳过。DMS上需完成首次Executor预检与真实写表验证。
