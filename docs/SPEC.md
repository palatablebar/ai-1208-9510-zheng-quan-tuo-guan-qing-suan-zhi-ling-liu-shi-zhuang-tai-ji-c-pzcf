# 证券托管清算指令流协议与数据契约规范

## 1. FIX-JSON 混合定界线协议语法

单条报文帧由开标签、竖线分隔的 FIX 标签头、可选 JSON 负载段及闭标签组成：

```text
<MSG type=TRANSFER>8=CUST|35=D|49=ICBC_SH|56=CSD_HK|11=ORD-1001|55=600519.SH|15=CNY|58=沪深托管账户|BODY={"amount":"125000.50","counterparty":"中登上海🏦","idem_key":"IDEM-1001"}</MSG>
```

### 1.1 语法要素

- **帧定界符**：以 `<MSG ...>` 起始、以 `</MSG>` 结束；支持无引号与双引号属性值（例如 `type=TRANSFER` 或 `type="TRANSFER"`）。
- **头部标签段**：由 `|` 分隔的 `TAG=VALUE` 键值对，关键标准标签如下：
  - `8`：协议标识（固定为 `CUST`）
  - `35`：报文动作类型码（`0` 批次头、`Q` 余额查询、`I` 头寸查询、`P` 预审、`L` 头寸锁定、`D` 净额划拨、`R` 冲正、`X` 释放锁定）
  - `49`：托管账户标识（`account_id`）
  - `56`：对手方/清算所标识（`clearing_house`）
  - `11`：指令流水号（`cl_ord_id`）
  - `55`：证券代码（`security_code`）
  - `15`：结算币种（`CNY` / `HKD` / `USD`）
  - `58`：账户中文名称或备注（支持多字节汉字、Emoji 及组合字符）
- **JSON 负载段**：以 `BODY=` 紧跟合法 JSON 对象（`{...}`），直至 `</MSG>` 闭合；字符串支持完整 JSON 转义序列（`\"`、`\\`、`\n`、`\uXXXX`）。金额字段必须使用十进制字符串（如 `"125000.50"` 或带千分位 `"1,250,000.50"`），严禁二进制浮点近似。
- **分段重复批次头**：分段导出流中重复出现的 `<MSG type=BATCH_HEADER>8=CUST|35=0|BATCH=...</MSG>` 视为分段定界标记，计入 `segment_count` 后透明跳过，不生成业务指令记录。

## 2. 清算指令生命周期状态机

按 `(account_id, cl_ord_id)` 维护状态转移矩阵：

| 当前状态 | 允许动作（`type` / `35`） | 目标状态 | 资金影响 |
|---|---|---|---|
| `IDLE` | `PRECHECK` (`35=P`) | `PRECHECKED` | 只读预审可用头寸与限额，不扣款 |
| `PRECHECKED` | `LOCK` (`35=L`) | `LOCKED` | 将 `principal + fee` 移入账户冻结头寸 `reserved_cash` |
| `LOCKED` | `TRANSFER` (`35=D`) | `SETTLED` | 从 `cash_balance` 与 `reserved_cash` 原子扣减并生成净额划款单 |
| `LOCKED` | `RELEASE` (`35=X`) | `RELEASED` | 释放冻结头寸 `reserved_cash` 回可用余额 |
| `SETTLED` | `REVERSAL` (`35=R`) | `REVERSED` | 原路退回 `principal + fee` 至 `cash_balance` 并生成冲正净额单 |
| `IDLE` | `TRANSFER` (`35=D`) | 仅在规则 `allow_direct_transfer=true` 且金额不超过 `small_ticket_direct_limit` 时允许直达 `SETTLED`，否则拒绝 | 同 `TRANSFER` |

只读类消息（`BALANCE_QUERY` `35=Q`、`POSITION_INQUIRY` `35=I`、`STATUS_PING`）不进入生命周期状态变更，闭合后立即走早吐通道。

### 2.1 规则世代（rule generation）版本边界

- 每条清算规则同时携带单调递增的版本号 `version` 与只进不退的世代号 `rule_generation`：`publish` 新版本时二者同时 +1；`rollback` 回滚到历史版本号时，版本号可以后退，但世代号仍取 `MAX(generation)+1` 继续前进。
- 会话开启时绑定当时的 `(bound_rule_version, bound_rule_generation)`。资金类指令的新鲜度以**世代相等**为权威裁决条件（版本号同时须相等）；因此回滚到某旧版本号后，在更早世代开启的会话依旧判定为 `STALE_RULE_VERSION`，不会因版本号重新相等而复活。
- 只读早吐不做世代拦截：陈旧会话的余额/头寸查询依旧即时返回，但快照中的限额、费率与剩余额度一律取自**当前生效规则**，并回显当前 `rule_version` 与 `rule_generation`，绝不返回历史过期限额。
- 每次切版/回滚对旧世代待提交帧的拦停都会写入 `quarantine_ledger`，记录 `bound_generation`、`active_generation`、绑定与生效版本号，形成可核对台账；已记账净额单（`net_vouchers`）同样留存其记账时的世代。

## 3. 十进制精度与资金守恒约定

- 所有金额、费率（`fee_bps`）与账户头寸均以 `decimal.Decimal` 存储与运算，持久化层以规范化定点字符串写入 SQLite WAL。
- 手续费计算公式：`fee = (principal * fee_bps / Decimal("10000")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)`。
- 净额划拨总额：`net_debit = principal + fee`。
- 账户可用头寸守恒：`available_cash = cash_balance - reserved_cash`，任何操作不得令 `available_cash < 0` 或 `reserved_cash < 0`。
- 单笔划拨须满足 `Decimal("0") < principal <= rule.single_transfer_cap`，且账户当日累计划拨 `intraday_settled + principal <= rule.intraday_account_cap`。

## 4. 诊断原因码与隔离事件契约

| 原因码 | 触发条件 | 流处理策略 |
|---|---|---|
| `UTF8_BAD_BYTE_RECOVERED` | 流中存在非法 UTF-8 字节或孤立续字节 | 按 GB18030 或 `\ufffd` 恢复并记录精确字节偏移，继续解析 |
| `BUFFER_BACKPRESSURE` | 单会话待消费字节超过 `max_session_buffer_bytes` | 拒绝本次写入并保留已有完整状态，提示上游降速 |
| `LEX_NESTING_OVERFLOW` | JSON 负载嵌套层级超过 `max_json_nesting_depth` | 隔离当前帧并重同步至下一 `<MSG` |
| `LEX_MALFORMED_SYNTAX` | 非法标签、未闭合引号或无效 JSON 语法 | 隔离当前帧并重同步至下一 `<MSG` |
| `UNCLOSED_FRAME_RESYNC` | 帧未闭合即遇到新的 `<MSG` 开标签 | 将残缺旧帧写入隔离台账，从新 `<MSG` 重新解析 |
| `TRUNCATED_EOF_FRAME` | 流在帧体或 JSON 未闭合处到达 EOF | 拒绝提交，将截断半帧写入隔离台账 |
| `FSM_ILLEGAL_TRANSITION` | 违反清算状态机合法转移表 | 隔离该指令，不改变原有指令状态与账户头寸 |
| `HEADROOM_EXCEEDED` | `net_debit` 超过账户实时 `available_cash` | 缓冲裁决拒绝扣款并转入隔离台账 |
| `SINGLE_CAP_EXCEEDED` | 单笔金额超过当前规则 `single_transfer_cap` | 超额熔断并转入隔离台账 |
| `INTRADAY_CAP_EXCEEDED` | 累计日间划拨超过当前规则 `intraday_account_cap` | 日间限额熔断并转入隔离台账 |
| `STALE_RULE_VERSION` | 会话绑定的规则世代已被发布或回滚取代（即使回滚后版本号相同） | 阻断未提交划拨并隔离陈旧待提交帧 |
| `OPTIMISTIC_LOCK_CONFLICT` | 提交携带的账户 `revision` 落后于数据库当前版本 | 拒绝覆盖，要求调用方刷新头寸后重试 |
| `DUPLICATE_IDEM_CONFLICT` | 同一 `idem_key` 以不同金额或指令参数重复提交 | 保留首笔已提交划款单，隔离冲突重放帧 |

## 5. CLI 与 HTTP 输出契约

- CLI 子命令 `demo`、`bench`、`fuzz` 均向标准输出打印合法 JSON（UTF-8），包含顶层 `"ok": true` 字段，成功退出码为 `0`。
- HTTP 服务基于标准库 `ThreadingHTTPServer`，全部 API 返回 `application/json; charset=utf-8`，支持并发线程安全读写 SQLite WAL。
