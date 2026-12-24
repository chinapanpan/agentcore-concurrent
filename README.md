# AgentCore concurrent

一个用户的多个聊天会话，共用一个 Amazon Bedrock AgentCore Runtime microVM。本仓库包含可部署的 Demo、压测脚本和汇总数据。

图文报告：https://cdn.chrisai.blog/agentcore/agentcore-concurrent.html

![架构](docs/architecture.svg)

## 结论

- 可行。`runtimeSessionId` 代表用户，`chat_id` 放在请求内容里，由容器内的程序区分会话。
- 默认的 2 核 8G 不能突破。设置 `minimumMemoryInMiB=8192` 后，可从 2 核 8G 基线突发到 8 核 32G，没有重启或爬坡，连续满载 30 分钟没有降速。
- 重进程最多 7 个。第 8 个会让聊天的附加延迟从约 0.13 秒升到约 0.3 秒。
- 每个重任务都要设内存上限。内存写满时，整个 microVM 会被替换。
- 单个 microVM 的连接上限：默认 250，8 核配置 550。短请求太密时，会更早被拒。错误码是 HTTP 424，正文里写着 429。

## 目录

| 路径 | 内容 |
|---|---|
| `agent/` | 容器里的 Agent 服务：会话切换、断线续接、DynamoDB 持久化、后台任务 |
| `cdk/` | Python CDK：三个 Runtime（固定、弹性、短寿命）和一张 DynamoDB 表 |
| `bench/` | 功能验证、扩容、并发、到期、发版测试 |
| `results/summary.json` | 汇总数据，报告图表的唯一来源 |
| `site/` | 报告页面的模板和构建脚本 |

## 部署

需要 Python 3.12、Docker（支持构建 arm64）、Node.js，以及已执行 `cdk bootstrap` 的账号。

```bash
python3.12 -m venv .venv && . .venv/bin/activate
pip install -r cdk/requirements.txt -r agent/requirements.txt aiohttp
export AWS_REGION=us-west-2 AWS_DEFAULT_REGION=us-west-2
cd cdk
npx aws-cdk@latest diff
npx aws-cdk@latest deploy --outputs-file ../outputs.json
cd ..
```

## 运行

```bash
python bench/demo.py                          # 功能验证，调用真实模型
python bench/scale.py cpu flex r1             # CPU 逐级加压，约 2 分钟
python bench/scale.py mem flex r1 28672       # 内存逐步写到 28 GB
python bench/scale.py cpu flex nice1 nice=10  # 降低重任务优先级（对照）
python bench/scale.py cpu flex head1 stages=0:10,5:15,6:15,7:15,8:15   # 留出空闲核
python bench/scale.py mem default protect 10240                # 写满内存，microVM 会被替换
python bench/scale.py mem default noprotect 10240 noprotect
python bench/scale.py mem flex oom 33792
python bench/scale.py mem default limit 10240 limit_mb=6000    # 超限任务只影响自己
python bench/scale.py soak flex s1 30         # 8 核满载 30 分钟
python bench/conc.py conn flex 550 a          # 并发连接
python bench/conc.py jobs flex 1000 b         # 后台任务
python bench/slots.py default 20 0            # 短请求频率
python bench/expiry.py                        # microVM 到期
python bench/rollover.py flex 480             # 运行期间另开终端部署新版本
TABLE_NAME=<输出中的 TableName> python tests/test_store.py   # 两个写入方同时写一个会话
```

`bench/summarize.py` 汇总的是整套测试，需要先跑完全部场景。压测会产生费用，请求太密可能触发入口的频率防护，返回 403。

## 用于生产前

- 这是 Demo。`runtimeSessionId` 必须由可信后端根据已登录用户生成，不能由客户端传入。
- `load`、`monitor`、`stats` 接口只用于压测，请删除。
- `request_id` 去重只在同一 microVM 的内存里有效，跨 microVM 需要持久化。
- 代码没有内置重任务的并发和内存限制，请按上面的结论加上。
- 弹性配置的基线按会话时长计费，空闲也算。
- DynamoDB 表设为删除栈时保留，需要手动清理。
