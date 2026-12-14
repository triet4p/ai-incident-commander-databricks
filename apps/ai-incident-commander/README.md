# Incident investigation probe app

Một Databricks App tối thiểu dùng để xác minh deployment: danh tính runtime
(App service principal), dependency đã khai báo, và một lượt gọi model tối
thiểu tới route đã duyệt — trước mọi inference nghiệp vụ. App không đọc dữ
liệu dự án, không gọi tool, không ghi trace; nó chỉ xuất assertion không thân
(body-free) và nhãn lỗi đóng.

## Thành phần

| File | Vai trò |
| --- | --- |
| `databricks.yml` | Declarative Automation Bundle: một App, secret resource `model-api-key` (chỉ tên scope/key), các pin phiên bản cấu hình/prompt/model/trace qua bundle variables. |
| `app.yaml` | Runtime của App: lệnh khởi động, health check `GET /health`, env `MODEL_API_KEY` lấy từ secret resource bằng `valueFrom` (không có giá trị secret trong mã hay cấu hình). |
| `app.py` | HTTP server stdlib: `GET /health`, `GET /probe` (assertion runtime + identity hiệu lực qua SDK), `POST /probe/model` (một request model tối thiểu, bỏ thân phản hồi). |
| `requirements.txt` | Phụ thuộc runtime đã khai báo (`databricks-sdk`, cùng khoảng với manifest gốc của repo). |

## Pin đã khóa

- Cấu hình ứng dụng: `incident-app-config/v1`; prompt probe: `incident-probe-prompt/v1`.
- Route model: adapter config `opencode-go-t14`, model ID `hy4-flash`, secret
  qua tham chiếu `API_KEY` / `OPENCODE_GO_API_KEY_T14` do runtime cấp lúc chạy.
- Vùng trace được duyệt cho các lượt sau: MLflow experiment
  `3151670112221752` (`mlflow-experiment:3151670112221752`). App probe này
  không xuất trace.
- Nội dung bundle: SHA-256 của cây thư mục bundle (liệt kê trong hồ sơ
  deployment tương ứng), truyền lúc validate/deploy bằng
  `--var bundle_sha256=<hash>`.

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
là riêng (theo tài liệu Databricks Apps + Bundles):

```bash
# Trong thư mục chứa databricks.yml, từ checkout đã đồng bộ đúng SHA:
databricks bundle validate --var bundle_sha256=<hash>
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

## Kiểm sau deploy

```bash
databricks apps get ai-incident-commander-app
databricks apps list-deployments ai-incident-commander-app
databricks apps logs ai-incident-commander-app
```

Qua URL App (phiên người dùng đã xác thực trên workspace):

- `GET /health` → `{"status":"ok"}`.
- `GET /probe` → assertion: tên App, workspace ID, `app_sp` rút gọn (đối chiếu
  service principal ID đã pin bằng cùng cách rút gọn), các pin phiên bản,
  trạng thái dependency, và `effective_identity` đọc qua SDK dưới credential
  runtime tự cấp của App SP.
- `POST /probe/model` → đúng một lượt probe model tối thiểu; chỉ xem nhãn
  trạng thái đóng, `finish_reason`, usage số và latency. Không kỳ vọng nội
  dung đáp án trong hồ sơ.

Nhãn evidence: validate/plan/readback metadata là `local`/`CLI-observed`;
chỉ assertion từ chính phiên App và kết quả model route trong phiên đó mới
là `platform`. Thiếu `platform` thì ghi GAP riêng kèm điều kiện mở lại,
không suy PASS cho MCP hay Lakebase từ deployment này.
