# 证券托管清算指令流式状态机与超额划拨缓冲裁决 设计文档

## 1. 项目定位与核心目标

- 应用领域：AI/ML - LLM
- 工程定位：面向托管银行日间证券清算流式报文的增量解析与头寸裁决引擎，通过逐字节等价状态机、精确十进制头寸校验与 SQLite WAL 持久化台账，输出经可用头寸与超额缓冲裁决核验的净额划款单。
- 目标场景：清算网关持续接收分段到达、可能跨分块截断多字节字符或嵌套 JSON 负载的 FIX-JSON 混合指令流；系统需对余额查询类消息即刻早吐，对划拨类消息执行完整帧缓冲、状态转移检查、限额熔断与规则版本核验后原子落盘。

## 2. 系统模块划分与调用入口

系统采用严格有向无环图（DAG）分层组织八个独立业务子包，跨子包仅通过公开契约与服务入口衔接：

| 子系统模块 | 核心职责 | 对外入口 | 核心实现 | 测试套件 |
|---|---|---|---|---|
| `custody_sqlite_wal` | SQLite WAL 账户头寸快照、清算规则版本、乐观锁与幂等流水表 | `CustodyWalStore` | `src/custody_settle_fsm/custody_sqlite_wal/service.py` | `tests/test_custody_sqlite_wal.py` |
| `utf8_swift_decoder` | 跨分块 UTF-8 多字节户名拼接、BOM 剥离、坏字节自愈与精确双偏移追踪 | `SwiftUtf8Decoder` | `src/custody_settle_fsm/utf8_swift_decoder/service.py` | `tests/test_utf8_swift_decoder.py` |
| `clearing_feed_intake` | 清算通道有界 `bytearray` 缓冲接入、托管户会话隔离、版本绑定与背压控制 | `ClearingFeedIntake` | `src/custody_settle_fsm/clearing_feed_intake/service.py` | `tests/test_clearing_feed_intake.py` |
| `pipe_json_lexer` | FIX 竖线标签字段、重复批次头识别与嵌套 JSON 负载增量词法状态机 | `PipeJsonLexer` | `src/custody_settle_fsm/pipe_json_lexer/service.py` | `tests/test_pipe_json_lexer.py` |
| `settlement_flow_fsm` | 预审/锁定/划拨/冲正/释放清算生命周期状态机与非法转移拦截 | `SettlementFlowFsm` | `src/custody_settle_fsm/settlement_flow_fsm/service.py` | `tests/test_settlement_flow_fsm.py` |
| `headroom_limit_guard` | 十进制精确头寸与费率计算、单笔及日间超额熔断与规则版本新鲜度核验 | `HeadroomLimitGuard` | `src/custody_settle_fsm/headroom_limit_guard/service.py` | `tests/test_headroom_limit_guard.py` |
| `invalid_instr_vault` | 超额指令、残缺报文、非法转移与冲突流水隔离存证及流重同步定位 | `InvalidInstrVault` | `src/custody_settle_fsm/invalid_instr_vault/service.py` | `tests/test_invalid_instr_vault.py` |
| `transfer_buffer_policy` | 只读查询早吐 vs 资金划拨全包核验缓冲裁决与规则切版旧帧冻结 | `TransferBufferPolicy` | `src/custody_settle_fsm/transfer_buffer_policy/service.py` | `tests/test_transfer_buffer_policy.py` |

顶层协调与交付入口位于 `src/custody_settle_fsm/coordinator.py`、`src/custody_settle_fsm/cli.py` 与 `src/custody_settle_fsm/http_api.py`。

## 3. 跨模块状态与版本传播链路

1. `custody_sqlite_wal` 维护单一真相源：托管账户当前现金头寸、冻结头寸、累计日间划拨额与行级修订号 `revision`，以及单调递增的清算限额规则版本 `rule_versions`。
2. `clearing_feed_intake` 打开托管户流会话时读取并锁定当时生效的规则版本快照 `bound_rule_version`，并为该会话分配独立有界读缓冲。
3. 字节块经 `utf8_swift_decoder` 转为带精确字符/字节偏移映射的文本片段，送入 `pipe_json_lexer` 产出增量词法记号，再由 `settlement_flow_fsm` 聚合帧结构并验证状态转移。
4. `transfer_buffer_policy` 依据消息语义分流：只读查询类事件不进写缓冲，直接早吐；资金类帧完整闭合后，调用 `headroom_limit_guard` 核验当前生效规则版本与会话绑定版本是否一致、十进制金额/费率与限额是否合规、可用头寸是否充足。
5. 核验通过后，在 `custody_sqlite_wal` 的 WAL 事务内带幂等键与账户乐观锁修订号原子提交净额划款单；若规则已升版或回滚，`clearing_feed_intake` 与 `transfer_buffer_policy` 立即阻断并隔离旧版未提交划拨帧，将其转入 `invalid_instr_vault` 而绝不修改账户头寸。

## 4. 关键边界条件与防错设计

| 边界场景 | 潜在风险 | 本项目设计策略 | 代码实现 | 验证测试 |
|---|---|---|---|---|
| 多字节汉字、Emoji 或组合字符跨 chunk 边界 | 直接按块解码引发 `UnicodeDecodeError` 或实体偏移错位 | 保留未完结 UTF-8 前导字节至下一块，维护逐字符原始偏移表 | `src/custody_settle_fsm/utf8_swift_decoder/service.py` | `tests/test_utf8_swift_decoder.py` |
| 流首 BOM 与遗留 GB18030 或坏字节混入 | 首标签带 `\ufeff` 无法匹配或整条清算流崩溃 | 逐字节状态机剥离 BOM，非法字节尝试 GB18030 识别否则替换并记诊断偏移 | `src/custody_settle_fsm/utf8_swift_decoder/service.py` | `tests/test_utf8_swift_decoder.py` |
| 任意分块切分（1 字节 / 随机 1-17 字节 / 整包） | 不同切分点导致词法或业务结果漂移 | 词法与协议状态机完全按单字符推进，不依赖块边界或换行假设 | `src/custody_settle_fsm/pipe_json_lexer/service.py` | `tests/test_pipe_json_lexer.py` |
| 分段清算导出流夹杂重复批次头帧 | 重复批次头被当成非法指令污染状态机 | 显式识别 `BATCH_HEADER` (`35=0`) 帧并累加分段计数后剔除 | `src/custody_settle_fsm/settlement_flow_fsm/service.py` | `tests/test_settlement_flow_fsm.py` |
| 非法状态跳跃或超深嵌套 JSON 报文 | 跳过预审/锁定直接划拨或递归爆栈 | 显式有限转移表校验生命周期，词法层实时追踪嵌套深度上限 | `src/custody_settle_fsm/settlement_flow_fsm/service.py` | `tests/test_settlement_flow_fsm.py` |
| EOF 截断半帧或未闭合标签 | 半包金额误记账或阻断同流后续报文 | 仅闭合帧可进入记账；EOF 残帧落隔离库，流中缺闭合符时重同步至下个 `<MSG` | `src/custody_settle_fsm/invalid_instr_vault/service.py` | `tests/test_invalid_instr_vault.py` |
| 规则切版或回滚时存在旧版会话待提交帧 | 按过期费率或旧限额放行高风险划拨 | 规则版本号之外另设单调递增、只进不退的 `rule_generation`（世代）：发布与回滚都开启新世代；会话绑定开启时的世代，新鲜度以世代裁决，回滚到同版本号也无法复活旧会话；旧世代待提交帧冻结隔离 | `src/custody_settle_fsm/transfer_buffer_policy/service.py`、`src/custody_settle_fsm/custody_sqlite_wal/service.py` | `tests/test_rule_generation_rollback.py` |
| 陈旧会话发起只读余额/头寸查询 | 早吐通道回退到历史规则，返回已失效限额 | 只读查询绕过写缓冲与世代闸门，始终读取当前生效规则的实时限额，并在快照中回显当前 `rule_version`/`rule_generation` 供核对 | `src/custody_settle_fsm/headroom_limit_guard/service.py` | `tests/test_readonly_early_emit_freshness.py` |
| 单字节逐字节推流相对整包吞吐坍缩 | 每字节触发 SQLite 规则往返与多次缓冲拷贝，吞吐仅整包约十分之一 | active 规则与活动世代进程内缓存（切版即失效）；协调器零拷贝快速路径直接把字节送入解码器，逐字节 ASCII 内联出 span；在途字节与物理缓冲共用同一硬背压配额 | `src/custody_settle_fsm/coordinator.py`、`src/custody_settle_fsm/clearing_feed_intake/service.py`、`src/custody_settle_fsm/utf8_swift_decoder/service.py` | `tests/test_byte_split_performance.py` |
| 并发修订冲突或网络重试重复提交 | 陈旧提交覆盖新头寸或同一划拨双重扣款 | SQLite WAL 事务内基于 `revision` 乐观锁更新并校验 `idem_key` 幂等摘要 | `src/custody_settle_fsm/custody_sqlite_wal/service.py` | `tests/test_custody_sqlite_wal.py` |

## 5. 性能、有界内存与运行隔离约定

- **有界内存**：会话读缓冲基于预分配偏移指针的 `bytearray` 消费与阈值压缩，避免反复拼接引起平方级时间与内存膨胀；单会话超过 `max_session_buffer_bytes` 时拒绝写入并返回背压诊断。
- **只读源码挂载兼容**：所有持久化数据库、WAL 副文件及临时运行产物默认写入 `DATA_DIR` 环境变量或系统临时目录，单元测试全部隔离在 `tempfile.TemporaryDirectory()`，源码目录在只读挂载下可完整通过全部测试与 CLI 命令。
