# 记忆之海（Memory Sea）

一套可独立部署的长期记忆服务：把对话里的“人话”沉淀为可检索、可回扩、可审计的记忆，通过标准 MCP 工具提供给任意智能体客户端。

- 只认定原文：上层都是可重建的投影；
- 只记人话：工具调用与思考过程不进入记忆面；
- 单写多读：写入只走一个中心，读取永远只读；
- 失败降级：记忆服务不可用时，客户端照常对话，只是暂时没有记忆。

完整的原理、概念与使用说明见 [docs/OVERVIEW.md](docs/OVERVIEW.md)。

## 目录

```text
engine/            核心实现
  sea_schema.py      schema 与连接
  sea_kinds.py       事件类型映射
  sea_ingest.py      入库、水位、幂等、冲突
  sea_project.py     会话 → 切片
  sea_query.py       五工具只读查询层
  sea_mcp_server.py  MCP stdio 门面
  sea_inject.py      “最近活动”注入块
  refine_router.py   整理任务的模型路由（可选）
  sea_selftest.py    自检
  ingest_http.py     回环入库服务（含 v2 路由）
  ingest_envelope.py 信封/摘要落库
  tests/             合成数据测试
deploy/            备份脚本与模型路由示例
docs/              概览与部署
integrations/dsh/  会话首步注入插件（DSH）
```

## 环境

- Python 3.11+（仅标准库：`sqlite3`、`json`、`http.server` 等）
- 无第三方依赖；测试需要 `pytest`
- 建议 Linux 或容器；数据目录不要放在双向同步盘中

## 快速开始

```bash
# 1) 自检：建临时库、跑核心断言
python -m engine.sea_selftest

# 2) 建一个演示库（合成对话，不含真实数据）
python examples/demo.py ./demo-memory

# 3) 生成一段“最近活动”
python -m engine.sea_inject --root ./demo-memory --days 30

# 4) 启动回环入库（令牌文件自行生成）
python -m engine.ingest_http --root ./demo-memory --port "$PORT" --token-file ./token.txt

# 5) 只读 MCP（stdio，由客户端拉起）
python -m engine.sea_mcp_server --root ./demo-memory
```

MCP 客户端配置：

```json
{
  "mcpServers": {
    "memory-sea": {
      "command": "python",
      "args": ["-m", "engine.sea_mcp_server", "--root", "/data/memory-sea"],
      "env": {
        "APCA_CALLER_ID": "owner",
        "APCA_SCOPES": "private",
        "APCA_LEVELS": "fact"
      }
    }
  }
}
```

五个工具：`memory_search`、`cooccur_search`、`entity_timeline`、`shell_get`、`memory_fetch`。

## 测试

```bash
python -m pytest engine/tests -q
```

测试全部使用临时目录与合成数据，不读真实会话、不联网。

## 安全

- 所有读路径先做可见性过滤，再召回；
- 未授权内容返回空集或“不存在”，不回显原因与计数；
- 令牌只存校验值，不落库；原文与查询不写普通日志；
- 生产环境请自行配置 TLS、访问控制与备份。

## 许可证

MIT，见 [LICENSE](LICENSE)。
