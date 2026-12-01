# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 在途交接

`POST /api/intake/handover` 或 `POST /api/dispatch/handovers` 登记节点交接（交出节点、接手节点、生效时刻）。批准后只覆盖**交出节点持有的未完成投递**，同消费组的其他节点保持各自租约：

```sh
curl -X POST http://127.0.0.1:8000/api/dispatch/handovers \
  -H 'Content-Type: application/json' \
  -d '{"交出节点":"N5","接手节点":"N7","生效时刻":"2026-12-01 10:00"}'
```

- 生效时刻前：原节点仍可用自己的租约办结；接手节点确认会返回 409 并说明资格生效时刻。
- 生效时刻起：原节点的租约与迟到回执失效（409，响应列出 `responsible` 与 `eligible_at`），接手节点凭 `worker` 或重送的 `token` 办结。
- 每条投递只有一个办结结果，`completed_by` 记录责任承担者；再次确认返回同一结果（`duplicate: true`），不会被重复派发。
- 重复批准同一交接不会重复重送；已办结的投递不会被再次派发；`撤回记录` 会把未办结投递退回原节点。

查询接口：`GET /api/dispatch/handovers/{id}`（含 `接手资格生效时刻`、在途与办结投递）、`GET /api/dispatch/nodes/{节点}/eligibility`（交出与接手双方都可查）、`GET /api/dispatch/jobs/{id}`（`handover`、`completion`、`责任承担者`、`handover_receipts`）。
