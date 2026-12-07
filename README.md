# 电梯安全监察调度服务

接收电梯档案、维保计划与故障处置请求，分配可过期的安全监察租约并核对回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 业务租约（`/api/business`）的交班一致性

领取、续约、超期清理与回执确认在同一个数据库事务内使用同一个时点，并以轮次（`term_no`）记录每次持有：

- 正常租期固定 60 分钟，接口字段与各操作原有的 404/409 失败返回保持不变。
- `POST /api/business/renew-lease` 支持 `request_id` 幂等号；不传时由令牌与续约时长派生。同一续约请求重放只回读首次结果（响应含 `replayed`、`still_effective`），不会再加一轮时长；即使原轮次已被超期释放并由他人接领，也只回读原轮次记录，不改动新持有人的有效期。
- 续约与回执都校验当前活跃轮次的令牌；旧令牌、旧回执只能查验历史，不能修改现状。过期租约续约会返回 409。
- `GET /api/business/lease-history/{task_id}` 按轮次还原领取、续约、释放、回执的实际时刻与不可变事件流，供重启后审计对账。
- `GET /api/business/lease-receipt?token=...` 凭原令牌区分：持有人是否已办成（`term_state=completed`）、凭证是否只剩历史效力（`token_active=false`）、当前谁有资格开工（`can_work_now`）。
- 升级前已处于 `claimed` 的任务会在首次访问时自动补登第一轮租约，轮次账保持连续。
