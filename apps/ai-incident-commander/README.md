# Incident investigation probe app

Một Databricks App tối thiểu dùng để xác minh deployment: danh tính runtime
(App service principal), dependency đã khai báo, và một lượt gọi model tối
thiểu tới route đã duyệt — trước mọi inference nghiệp vụ. App không đọc dữ
liệu dự án, không gọi tool, không ghi trace; nó chỉ xuất assertion không thân
(body-free) và nhãn lỗi đóng.

## Thành phần

| File | Vai trò |
| --- | --- |
| `databricks.yml` | Declarative Automation Bundle: một App và hai secret resource `model-api-key`, `mcp-denied-principal-secret` (chỉ tên scope/key). |
| `app.yaml` | Runtime của App: lệnh khởi động, health check `GET /health`, pin cấu hình/prompt/model/trace bằng giá trị literal không nhạy cảm, và env `MODEL_API_KEY` lấy từ secret resource bằng `valueFrom`. |
| `app.py` | HTTP server stdlib: `GET /health`, `GET /probe` (assertion runtime + identity hiệu lực qua SDK), `POST /probe/model` (một request model tối thiểu, bỏ thân phản hồi), `GET /probe/mcp/route`, `POST /probe/mcp`, `POST /probe/mcp/denied-principal`, `POST /probe/investigate`. Candidate này không có route `POST /probe/producer-output`. |
| `mcp_route.py` | Client của managed MCP endpoint cho UC function v2: dựng server từ `DatabricksMCPServer.from_uc_function`, chỉ chuyển hai tham số đóng đã validate, kiểm lát cắt trả về và nối output/trace bằng ID cứng. Mọi đường gọi tool (kể cả discovery và probe không qua chọn ca) đều resolve cấu hình allowlist/FQN/mode trước khi tạo client. |
| `investigate_probe.py` | Một lượt điều tra có giới hạn theo một trong hai arm ứng viên (`direct`/`on-demand`): tối đa một tool call và hai model step, tham số tool đóng theo pin của MCP route, citation chỉ khi tool leg tự cấp trong lượt này; arm hoàn thành phát một bundle claim-level `answer-producer-output/v1` từ chính delivery của lượt vào store app-owned; response không chứa nội dung provider hay bytes bundle. |
| `producer_bundle_store.py` | Row versioned của bundle producer trong schema riêng của App trên Lakebase (`incident_memory_app.producer_bundles_v1`): append theo version có guard, đọc đúng row theo khóa run/call/citation cho bước đặt trusted-setup ở phía server (không bao giờ chọn theo độ mới); mọi lỗi đóng thành nhãn stage, không lộ token/payload. |
| `requirements.txt` | Phụ thuộc runtime đã khai báo (`databricks-sdk`, `databricks-langchain`/`langchain`/`mcp` cho managed MCP client). |

## Pin đã khóa

- Cấu hình ứng dụng: `incident-app-config/v1`; prompt probe: `incident-probe-prompt/v1`.
- Route model: adapter config `opencode-go-t14`, model ID `hy4-flash`, secret
  qua tham chiếu `API_KEY` / `OPENCODE_GO_API_KEY_T14` do runtime cấp lúc chạy.
- Route MCP: `ai_incident_commander.gold_layer.read_incident_timeline_v2`,
  endpoint managed `/api/2.0/mcp/functions/ai_incident_commander/gold_layer/read_incident_timeline_v2`,
  connection name `gold-timeline-v2`, execution mode `DEFINER`. Chỉ hai tham
  số đóng `p_evidence_type=ALERT_EVENT`, `p_service_id=checkout-api` được chấp
  nhận; mọi field khác (SQL, incident, cutoff, window, batch, cursor) bị từ
  chối trước khi gọi tool.
- Ca âm cùng deployment: `POST /probe/mcp/denied-principal` chạy đúng route MCP,
  pin và hai tham số đóng như ca dương, chỉ khác credential: OAuth M2M scoped
  `unity-catalog` của một service principal chuyên dụng có `USE CATALOG`/`USE
  SCHEMA` nhưng thiếu `EXECUTE` trên function (client ID được pin trong
  `mcp_route.py`, secret chỉ qua secret resource `mcp-denied-principal-secret`).
  Thiếu secret thì fail-closed `DENIED_PRINCIPAL_NOT_CONFIGURED`, không bao giờ
  fallback về App SP. Chỉ `PERMISSION_DENIED` thật từ platform mới là deny;
  lỗi transport chung giữ nguyên nhãn đóng và không được gán nhãn deny.
- Vùng trace được duyệt cho các lượt sau: MLflow experiment
  `3151670112221752` (`mlflow-experiment:3151670112221752`). App probe này
  không xuất trace.
- Nội dung bundle: SHA-256 của cây thư mục bundle được ghi trong manifest
  deployment tương ứng; hash chỉ là evidence, không được hardcode vào App env.

## Điều kiện trước khi deploy

1. Source phải nằm trên Databricks Git folder tại đúng ref/full SHA đã duyệt
   (đối chiếu local → GitHub → Git folder theo runbook đồng bộ Git). Không
   chạy từ thư mục upload rời hay từ `artifacts/`.
2. Kiểm quota Free Edition trên workspace đích: số App/tài khoản còn trống,
   endpoint model/scope secret/vùng trace tồn tại. Quota khả dụng chỉ là
   điều kiện mở cổng deploy, không phải bằng chứng chạy.
3. App service principal nhận quyền `READ` trên secret resource đúng scope/key
   ở trên khi App được tạo từ bundle; không cấp quyền rộng hơn.

## Deploy, redeploy, rollback

Bundle tạo App resource nhưng không tự chạy App lên compute; bước deploy App
là riêng (theo tài liệu Databricks Apps + Bundles). Lưu ý quan sát trên
workspace này: `apps deploy` một mình không tự bind resource mới khai trong
`databricks.yml` — phải chạy `bundle deploy` để áp resource (gồm `postgres`
binding tạo/tái dùng Postgres role của App service principal với quyền tối
thiểu `CAN_CONNECT_AND_CREATE` trên đúng database đã pin) trước hoặc kèm
`apps deploy`:

```bash
# Trong thư mục chứa databricks.yml, từ checkout đã đồng bộ đúng SHA:
databricks bundle validate
databricks bundle deploy
databricks apps deploy ai-incident-commander-app \
  --git-commit <full-sha> \
  --git-source-code-path apps/ai-incident-commander
databricks apps list-deployments ai-incident-commander-app
databricks apps get ai-incident-commander-app
```

- **Redeploy:** lặp lại `apps deploy` với commit mới; deployment mới thay
  phiên bản đang chạy và health check `/health` phải đạt 2xx trong thời hạn.
- **Rollback:** không có thao tác rollback một chạm; redeploy lại commit ổn
  định trước đó (chính là phiên bản trong lịch sử deployment). Ghi commit
  đích rollback trong hồ sơ trước khi thực hiện.
- App Free Edition tự dừng sau 24 giờ kể từ lần start/update/redeploy; mở
  lại bằng `databricks apps start ai-incident-commander-app` khi cần lượt
  kiểm mới và ghi lại deployment/version tương ứng.
- Governance đầy đủ (pin snapshot, identity tối thiểu, ranh giới
  export/egress, chỉ mục assertion ↔ run/call/ref) và hướng dẫn tái hiện
  các lượt đã khóa nằm ở
  [`artifacts/sprint-13/t11-runbook/runbook.md`](../../artifacts/sprint-13/t11-runbook/runbook.md);
  file này giữ hướng dẫn route/probe của chính App.

## Kiểm sau deploy

```bash
databricks apps get ai-incident-commander-app
databricks apps list-deployments ai-incident-commander-app
databricks apps logs ai-incident-commander-app
```

Qua URL App (phiên người dùng đã xác thực trên workspace):

- `GET /health` → `{"status":"ok"}`.
- `GET /probe` → assertion gồm `observed_at` theo ISO-8601 UTC,
  `deployment_id="not_exposed"` (Apps runtime không cung cấp ID deployment
  trong env đã duyệt), tên App, workspace ID, `app_sp` rút gọn, các pin phiên
  bản, trạng thái dependency và `effective_identity` đọc qua SDK dưới
  credential runtime tự cấp của App SP. Lỗi SDK trả loại exception và
  fingerprint SHA-256 rút gọn, không trả nguyên văn message/request details.
- `POST /probe/model` → đúng một lượt probe theo `APP_MODEL_ID` từ runtime;
  nếu pin thiếu, route không được gọi. Chỉ xem nhãn trạng thái đóng,
  `finish_reason`, usage số và latency. Không kỳ vọng nội dung đáp án trong
  hồ sơ.
- `GET /probe/mcp/route` → assertion cấu hình route managed: FQN function, URL
  được dựng từ pin và host runtime, hai tham số đóng, lát cắt đã khóa và trạng
  thái dependency. Không trả secret hay payload.
- `POST /probe/mcp` với body `{"arguments": {"p_evidence_type": "ALERT_EVENT",
  "p_service_id": "checkout-api"}}` → discover đúng một tool, call qua MCP,
  trả một lát cắt đã kiểm pin kèm `run_id`, `mcp_call_id`, reference và citation
  cùng một `trace_event`. Case ngoài hợp đồng trả `REJECTED` kèm reason code,
  `result/reference/citation=null` ở cả response lẫn trace. Body thiếu hẳn
  field `arguments` (kể cả `{}`) cũng trả `REJECTED`/`ARGS_INVALID` đóng như
  vậy — không mặc định field thiếu thành `arguments={}` hợp lệ; chỉ body có
  field `arguments` hiện diện (kể cả `{"arguments": {}}`) mới vào route. Không trả
  observation text, measurement hay payload thô.
- `POST /probe/investigate` với body đóng đúng `{"mode": "direct"}` (hoặc
  `on-demand`), kèm trường tùy chọn duy nhất `case_id` → một arm
  điều tra có giới hạn rồi trả tóm tắt không
  thân gồm pin, thời gian từng pha, số model step/tool call và chuỗi
  discover → call → source ref → citation khi tool leg cấp. Case được chọn
  chỉ bằng `case_id` tra trong allowlist cấu hình triển khai
  (`APP_CASE_ALLOWLIST_JSON` trong `app.yaml`): toàn bộ pin của ca (incident,
  environment, service, evidence type, batch, cutoff, cửa sổ thời gian) đến
  từ cấu hình đó và được managed route kiểm lại trên từng hàng trả về; caller
  không gửi được trường pin nào khác, ca ngoài allowlist bị từ chối
  (`CASE_NOT_ALLOWLISTED`) trước mọi model/tool call, và cấu hình allowlist
  sai bị đóng fail-closed (`CASE_CONFIG_INVALID`). Bản ứng viên hiện tại
  duyệt đúng một ca holdout đã khóa — ca mà function pinned v2 phục vụ
  được; env thiếu/sai, ca D/split lạ/ID lạ đều bị chối trước model/tool,
  không có ca mặc định ngầm khi thiếu cấu hình. Phạm vi arm của ứng viên
  là `direct` + `on-demand` theo provenance đã khóa, chờ owner chốt; mode
  khác (gồm `preload`) trả `MODE_INVALID` trước mọi leg. Thiếu `case_id`
  thì dùng ca mặc định của allowlist (chính ca holdout đó).
  `direct` gọi
  tool lập trình không qua model; `on-demand` gửi
  tên-only ở step 1, discover sau khi model chọn tool và gửi schema đã
  discover để model đề xuất lại ở step 2 — chỉ proposal step 2 sau
  parse/validate mới được gọi tool; proposal step 1 (chưa có schema) chỉ
  được ghi lại để chẩn đoán, không thực thi, và on-demand không còn model
  step riêng sau tool trong trần hai step. Tham số do model đề xuất ngoài hợp đồng đóng, tool không
  pin, hoặc leg bị từ chối đều fail-closed trước khi cấp citation. Mọi giá
  trị đều từ lượt live trong request, không pre-seed. Ngân sách token đầu
  ra: step 1 giữ baseline 512; step 2 (on-demand đề xuất lại từ schema)
  dùng pin riêng `APP_STEP2_MAX_TOKENS` (mặc định
  2048, không bao giờ thấp hơn baseline 512) và được ghi trong
  `pins.step2_max_tokens` của tóm tắt. Step 2 của on-demand kết thúc
  `length` (bị cắt ở trần) trả `FAILED_MODEL_STEP2`/`OUTPUT_TRUNCATED`,
  không báo `COMPLETED`, và truncation dừng trước khi proposal được
  parse để gọi tool. Khi arm hoàn thành (`direct` OK hoặc
  `on-demand` `COMPLETED`), route còn phát một bundle claim-level
  `answer-producer-output/v1` đúc từ chính delivery của lượt đó — một claim
  `TIMELINE` (`claim_<evidence_id>`) trích citation tool leg đã cấp trong
  lượt, kèm `grants`, `delivered_evidence_keys`, pins của lượt (run/arm/mcp
  call) và `trace_event` nối `run_id`/`mcp_call_id`/`citation_id`/`ref_id` —
  rồi append vào cùng bảng bundle Lakebase app-owned như producer-output;
  response vẫn body-free, chỉ thêm outcome đóng `claim_publish`
  (`PUBLISHED`/`NOT_PUBLISHED`, số claim, citation, bundle version/hash).
  Đường không hoàn thành, step 2 bị cắt, delivery mất grant, delivery
  thiếu/sai field đóng (evidence id/kind, payload sha, source pointer, ref)
  đều không publish và store không được gọi; riêng store lỗi thì store đã
  được gọi nhưng raise hoặc trả `stored=false` nên publish không thành
  công. Mọi đường này `claim_publish` báo `NOT_PUBLISHED` kèm reason đóng
  (`STORE_UNAVAILABLE` cho store lỗi), trạng thái arm không đổi. Bundle của
  investigate không có memory leg nên `trace_complete=false` — nó là bản ghi
  nối khóa của lượt, không phải bằng chứng fresh-verify từ memory leg.
- `POST /probe/mcp/denied-principal` với cùng body → cùng một lượt probe dưới
  principal thiếu `EXECUTE`: kỳ vọng `REJECTED`/`PERMISSION_DENIED` kèm
  `run_id`/`mcp_call_id`, `result/reference/citation=null` ở cả response lẫn trace. Trước khi chạy ca này, `GET /probe/mcp/route` phải báo
  `denied_principal_configured=true` (secret resource đã bind và có giá trị);
  nếu không, kết quả chỉ là `DENIED_PRINCIPAL_NOT_CONFIGURED` chứ không phải
  deny. Không sửa ACL production để tạo ca âm.
- `GET /probe/lakebase` → một lượt kết nối Lakebase chỉ-đọc trong phiên App:
  runtime inject `PG*` cho `postgres` resource đã bind, chính App service
  principal mint credential database ngắn hạn qua SDK cho endpoint đã pin
  (`LAKEBASE_ENDPOINT`), chạy `SELECT 1` và đọc `current_user`/
  `current_database` cùng quyền `CONNECT`/`CREATE` và thuộc tính role quan
  sát được. Response chỉ có nhãn đóng, identity rút gọn và boolean;
  credential không bao giờ bị log/echo và không nhận credential từ request.
  Thiếu binding thì trả `LAKEBASE_BINDING_MISSING` (fail-closed), không thử
  kết nối. Chỉ `SELECT 1` là xác nhận preflight; không đọc/ghi dữ liệu vận hành.
- `GET /probe/scorer-canary` → route vận hành có giới hạn (không phải tool
  của agent): dưới App service principal duy nhất, thử đọc marker canary cố
  định trong `scorer_only.frozen_inputs` và ghi marker nhỏ cố định không
  overwrite vào đích canary mới trong `scorer_only.verdicts`, qua Files API
  bằng OAuth do runtime App cấp. Route không nhận bất kỳ input nào từ caller
  (path có query hoặc `POST` đều `404` đóng); response body-free gồm identity
  rút gọn, mã kết quả từng thao tác và correlation ID. Chỉ lỗi quyền thật từ
  nền tảng cho đúng thao tác mới tính `DENIED` (cần cả đọc lẫn ghi `DENIED`
  cho trạng thái tổng); lỗi auth/mạng/not-found/đã-tồn-tại/không phân loại là
  mã riêng, không phải deny. Đọc/ghi thành công ngoài dự kiến trả
  `UNEXPECTED_ALLOW`, không lộ nội dung và không thử thao tác ghi tiếp —
  dừng và giữ `LOCKED`. Marker đọc do principal đã duyệt chuẩn bị/dọn trong
  phạm vi quyền sẵn có của nó; route này không cấp thêm quyền nào cho App
  service principal và không list vùng scorer. Bằng chứng deny trên nền
  tảng chỉ đạt khi route này chạy trên deployment đã duyệt có canary chuẩn
  bị sẵn (điều kiện của bước kiểm tiếp theo); chạy local không chứng minh
  quyền trên workspace.
- `POST /probe/memory/checkpoint` với body gồm `session_id`, `incident_id`,
  `affected_service_id`, `batch_id` (batch Gold), `retrieval_snapshot_sha256`,
  `evidence_refs` (mỗi ref: `evidence_key`, `evidence_kind`,
  `content_sha256`, `source_pointer`) và `ttl_seconds` tùy chọn → ghi thêm
  (append-only) checkpoint vào bảng `incident_memory_app.memory_checkpoints_v1`
  trong database Lakebase đã bind, khóa theo `(namespace_alias, incident_id,
  checkpoint_version)` — không khóa theo process. Schema riêng của App
  (`incident_memory_app`, không dùng schema tiền lệ của owner) và bảng được
  tạo idempotent (`IF NOT EXISTS`) bằng quyền `CREATE` tối thiểu của App
  service principal trên database đã bind — App sở hữu schema của mình nên
  tự tạo bảng trong đó. Response chỉ gồm nhãn đóng, `checkpoint_id` (hash toàn vẹn của
  bản ghi) và các pin phạm vi.
- `GET /probe/memory/resume?incident_id=…&affected_service_id=…&batch_id=…&retrieval_snapshot_sha256=…&evidence_refs=<evidence_key>:<content_sha256>[,…]`
  → đọc lại checkpoint hiện tại của đúng incident đó trong phiên mới, đối
  chiếu incident/service/batch/snapshot và từng ref đã trình bày, kiểm tra
  TTL và integrity hash. Chỉ khi khớp toàn bộ và chưa hết TTL mới trả
  `FOUND_FRESH` kèm `citation_allowed=true`, `checkpoint_id` và các ref đã
  lưu; incident khác (dù cùng service) trả `ABSENT`, sai pin/ref trả `STALE`
  kèm reason đóng, store không khả dụng trả `STORE_UNAVAILABLE` — mọi trường
  hợp không fresh đều không trả ref và không được cấp citation. Không có
  fallback sang state trong process hay file local.
- Candidate này không có route `POST /probe/producer-output`: composer
  demo cũ pin cứng ca dev cùng retrieval snapshot của ca đó và không mang
  arm pin, nên không phục vụ được ca holdout đã khóa và không khớp khóa
  placement theo arm; giữ lại route đó sẽ tự mở một đường gọi tool ngoài
  resolver. Gọi route này trả `404` đóng và không gọi MCP, memory hay
  bundle store. Đường producer của ứng viên là claim publish từ chính
  delivery của lượt investigate hoàn thành (mục trên). Việc đặt bundle
  vào vùng scorer vẫn là bước trusted-setup riêng
  (`notebooks/producer_output_place.py`) đọc đúng một row từ Lakebase
  phía server theo khóa chính xác caller chỉ định
  (case/split/arm/run/call/citation/ref/hash) — không chọn hàng mới nhất
  — kiểm sha lưu trữ và khóa nối run/call/citation/ref giữa cột, pins và
  trace, từ chối bundle holdout khi chưa có duyệt mở tường minh
  (`open_holdout=true`), rồi đặt vào path mới không overwrite kèm
  provenance ghi identity người đặt, thời điểm, bảng/row nguồn và khóa nối.

Sau khi bundle đã đặt, bước khóa freeze (`notebooks/answer_freeze_lock.py`,
mode `lock`, identity trusted-setup) suy nhãn độc lập từ đúng một hàng fact
Gold đã pin trên Databricks (fact/as-of/window, không đọc đáp án ứng viên),
khóa freeze trên các pin invariant mà mọi bundle đã đặt của cohort tái tạo
được, và ghi bundle chấm mới theo từng arm (freeze/labels/producer nguyên
bytes/provenance, không overwrite). Lượt `verify` dưới identity scorer đọc
lại nội dung và tái tính mọi digest/ràng buộc (freeze id, case-set hash,
hash file, pin, split) mà không chấm điểm và không mở holdout; bước chấm
riêng vẫn dùng scorer đã khóa trên bundle đã khóa này.

Riêng holdout, cùng notebook có mode `lock_holdout`/`verify_holdout` khóa
một freeze/labels producer-less trước khi ứng viên sinh output: nhãn suy
từ đúng một hàng fact Gold đã pin của case/batch mới, pin invariant nối
các khóa từ hàng Gold đó (incident/môi trường/service/batch/cutoff đúng
serialization của producer) với pin ứng viên khai trong cấu hình App đã
đồng bộ, và tập case phải tách biệt (disjoint) với freeze dev đã khóa —
đều kiểm tại Databricks, ghi append-only một bundle freeze/labels/
provenance. Cả hai mode đều từ chối `open_holdout=true`: khóa không phải
mở cổng, và không có producer nào được tạo hay chấm ở bước này; việc mở
cổng và chấm holdout thuộc lượt riêng được duyệt tường minh sau đó.

Nhãn evidence: validate/plan/readback metadata là `local`/`CLI-observed`;
chỉ assertion từ chính phiên App và kết quả model route trong phiên đó mới
là `platform`. Thiếu `platform` thì ghi GAP riêng kèm điều kiện mở lại,
không suy PASS cho MCP hay Lakebase từ deployment này.
