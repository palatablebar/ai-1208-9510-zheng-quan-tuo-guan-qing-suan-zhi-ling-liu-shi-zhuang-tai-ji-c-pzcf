> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# 证券托管清算指令流式状态机与超额划拨缓冲裁决（`custody_settle_fsm`）

面向托管银行日间证券清算场景的纯 Python 3.11 标准库流式指令解析与缓冲裁决引擎。系统接收 FIX-JSON 混合定界字节流（`<MSG type=...> 8=CUST|35=D|... |BODY={json}</MSG>`），在任意字节切分下保持逐事件等价解析，结合 SQLite WAL 持久化头寸与清算规则版本，执行余额查询早吐与大额划拨全包核验裁决，输出经精确十进制核验的净额划款单。

## 核心能力

- **任意字节切分等价解析**：无论上游字节流按 1 字节逐字节送入、按 1–17 字节随机分块送入还是整包一次性送入，UTF-8 解码、词法扫描、清算协议状态机、头寸校验与最终净额划款结果均严格一致。
- **跨分块 UTF-8 与坏字节自愈**：支持流首及分段 UTF-8 BOM（`\xef\xbb\xbf`）剥离、跨块多字节汉字/Emoji/组合字符拼接、原文字符与字节双偏移精确还原，以及孤立续字节与遗留 GB18030 字段自愈。
- **有界流式缓冲与背压控制**：每个托管户会话维护独立有界 `bytearray` 读缓冲与游标压缩策略，避免拼接拷贝退化，超过单会话配额时显式触发背压错误。
- **清算状态机与超额缓冲裁决**：
  - 只读类指令（`BALANCE_QUERY`、`POSITION_INQUIRY`）在帧就绪后走增量早吐通道，直接返回实时可用头寸快照；
  - 资金变更类指令（`PRECHECK`、`LOCK`、`TRANSFER`、`REVERSAL`、`RELEASE`）进入缓冲校验通道，须完成整帧闭合、状态机合法转移、十进制费率与头寸核验、单笔与日间限额校验后，方可在 SQLite WAL 事务内原子记账。
- **规则版本传播与并发乐观锁**：清算限额与费率规则在 SQLite WAL 内按单调版本持久化；规则升版或回滚后自动阻断旧版会话未提交划拨，账户更新采用行级修订号乐观锁与幂等键防重复扣款。
- **异常隔离与流重同步**：超额指令、非法状态转移、超深嵌套、未闭合标签、EOF 截断尾包及冲突重复流水统一写入隔离台账，并自动重同步至下一有效 `<MSG` 帧标记，不污染同流后续合法指令。

## 快速运行（零第三方依赖，Python 3.11+）

```bash
# 运行完整单元测试套件
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 演示端到端清算指令流处理
PYTHONPATH=src python3 -m custody_settle_fsm.cli demo

# 运行吞吐、P95 时延与 tracemalloc 峰值内存压测
PYTHONPATH=src python3 -m custody_settle_fsm.cli bench --items 600

# 运行随机切分等价、畸形字节与截断重放模糊验证
PYTHONPATH=src python3 -m custody_settle_fsm.cli fuzz --seed 42 --iterations 40

# 启动 HTTP 诊断与业务服务（默认监听 0.0.0.0:8000）
PYTHONPATH=src python3 -m custody_settle_fsm.cli serve --host 0.0.0.0 --port 8000
```

## Docker Compose 部署

```bash
docker compose up -d --build
curl -fsS http://127.0.0.1:18339/healthz
curl -fsS http://127.0.0.1:18339/routes
docker compose down --remove-orphans
```

## HTTP 接口摘要

| 方法 | 路径 | 说明 |
|---|---|---|
| `GET` | `/healthz` | 服务健康与存储状态探针 |
| `GET` | `/routes` | 已注册 HTTP 路由清单 |
| `GET` | `/api/v1/accounts` | 查询全部托管账户头寸快照 |
| `POST` | `/api/v1/accounts` | 开户或追加托管账户可用头寸 |
| `POST` | `/api/v1/streams/ingest` | 注入 FIX-JSON 清算流并返回早吐事件、净额划款单与隔离记录 |
| `GET` | `/api/v1/vouchers` | 查询已记账净额划款单流水 |
| `GET` | `/api/v1/quarantine` | 查询已隔离异常指令台账 |
| `GET` | `/api/v1/rules` | 查询清算限额与费率规则版本历史 |
| `POST` | `/api/v1/rules/switch` | 发布新规则版本或回滚至历史版本并阻断旧版陈旧会话 |

## 文档导航

- 系统设计与子包边界见 `docs/DESIGN.md`
- 线协议语法、状态转移矩阵与十进制数据规范见 `docs/SPEC.md`
