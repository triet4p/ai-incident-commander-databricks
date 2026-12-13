# Hướng dẫn tái tạo Sprint 6 — SQL chuẩn và Genie cho dữ liệu có cấu trúc

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Scope và câu hỏi cũ là tư liệu; SQL/Genie mới chạy trên Databricks từ cùng Gold snapshot do replay dựng. Không chạy harness/probe nghiệp vụ local. Xem [luật hiện hành](../.agents/rules/execution-evidence.md) và [chốt baseline S09](../artifacts/sprint-9/t13-close/closeout.md) (ma trận gate + lệnh mở lại từng nhánh).

Hồ sơ ghi lại fixture/selector, cấu hình Genie, SQL chuẩn và các cổng bị
chặn quota tại lần đóng ngày 2026-12-11. Kết quả dưới đây thuộc các lượt
S06-T01..S06-T07, không phải evidence live mới.

Ranh giới xuất bản của guide: không nhãn case riêng, không kỳ vọng riêng
ngoài các số đã công bố trong [đặc tả bộ ca](sprint-6-case-spec.md) và
[SQL chuẩn](sprint-6-standard-sql.md), không sentinel, không secret/token,
không body corpus hay runbook, và không ảnh login/MFA. Input gửi vào Genie
chỉ là input tối thiểu đã duyệt ở mục 4.3; kỳ vọng số chỉ dùng để đối chiếu
local sau khi chạy, tuyệt đối không gửi kèm vào Genie.

Nhãn trạng thái dùng xuyên suốt, giữ nguyên từ các task trước:

- `quan sát`: phép kiểm thật đã chạy trên workspace này, có bề mặt và bằng
  chứng đã lọc.
- `công bố`: giới hạn hoặc hình dạng API do Databricks công bố trong tài
  liệu chính thức.
- `chưa xác minh`: chưa có phép kiểm nào xác nhận được.
- `bị chặn`: phép kiểm không thực hiện được vì quota/budget ngày hoặc cổng
  phê duyệt đóng.

## 1. Verdict riêng từng bề mặt (đọc trước khi chọn nhánh)

Ba bề mặt không gộp chung một verdict. Trạng thái tại ngày chốt
2026-12-11 (UTC) như sau:

| Bề mặt | Verdict | Bằng chứng chốt |
| --- | --- | --- |
| SQL live trên warehouse dự án | **Bị chặn quota** — chưa có verdict live nào của Sprint 6 | S06-T04: `warehouses start` bị từ chối "hit your free daily limit" ở cả lượt đầu và lượt thử lại A2 cùng ngày; `SELECT 1` và sáu lượt ca đã pin không chạy (`live_cases: null`). Logic SQL đã kiểm local ở S06-T03 (mục 4.2) nhưng đó không phải bằng chứng live |
| Genie: tạo lab + áp cấu hình + đọc lại | **Đạt** trên bề mặt CLI của lab Sprint 6 | S06-T05: tạo được lab mới riêng, đọc lại khớp ngữ nghĩa (2 bảng, câu hỏi mẫu, 10 instructions, 4 trusted asset), review c1 round 2 PASS |
| Genie: hỏi thật (UI/CLI chat) | **Bị chặn quota/budget** — không lượt nào có câu trả lời | S06-T06 lượt T1/S06-C01 kết thúc `FAILED` với lỗi cấp message `RESOURCE_EXHAUSTED` (budget ngày); T2–T5 ghi `not_run`; review c1 PASS trên nhánh bị chặn |
| Genie API/runtime đích (tích hợp S04) | **Không-chọn-tích-hợp trong S06**; bước 1 read-only qua CLI đạt, chưa xác minh đường runtime | S06-T07: cả ba cổng bước 2 đóng (thiếu phê duyệt route/runtime, quota chặn thực thi, chưa có đối chứng SQL live); `questions_sent: 0`; review c1 PASS |

Hệ quả: phần đã thực hành thật là preflight, đặc tả ca, SQL chuẩn kiểm
local, tạo/đọc lại lab Genie và probe read-only/runtime-gate. Phần chưa
thực hành là chạy SQL live trên warehouse, hỏi Genie thành công (kể cả ca
mơ hồ/thiếu), dấu hiệu *verified* của trusted asset, và gọi Genie từ
notebook/runtime đích. Mục 7 ghi lệnh mở lại từng phần; không được tính
phần bị chặn là đã thực hành.

## 2. Danh tính đóng băng đối chiếu trước mọi bước

Đối chiếu các hằng số này trước khi chạy bất cứ nhánh nào; lệch một hằng
là lệch phạm vi bằng chứng, dừng và kiểm lại thay vì chạy tiếp.

| Hạng mục | Giá trị đã đóng băng |
| --- | --- |
| Freeze bộ case fleet-v2 (S05) | `cc407677838b52976be264bfcebe294c62aff3860df6700a4690c4a6e7c52ac1` |
| Snapshot corpus | `90d6c2d951c5f1dc649609e8748f708c0f5fb8efafd58913506251df6c64f25f` |
| Batch fleet-v2 chính / correction | `batch-2bb0f3dad240ec06a2c4dc81` / `batch-8dc14c48198f73d154729d44` |
| Batch v1 (lát cắt walkthrough-a) | `batch-d4abd05d39f9e7f9df9935da` |
| Baseline S04 đối chiếu | snapshot `3afc2878` (mục 6) |

Selector dùng cho mọi ca số: đúng một cặp
`(incident_id, diagnostic_cutoff_utc)` trong
`ai_incident_commander.gold_layer.incident_timeline`, thêm environment
`synthetic-production`, canonical `service_id`, cửa sổ UTC nửa mở
`[window_start_utc, window_end_utc)`, và hai chân thời gian tách riêng
`event_time_utc <= diagnostic_cutoff_utc` cùng
`source_available_at_utc <= diagnostic_cutoff_utc` (mốc đúng bằng cutoff
được tính). Không lọc cả Gold theo `batch_id`, không lấy lát cắt mới nhất.
Corpus chỉ dùng để đối chiếu vai trò retrieval của S04/S05 (mục 6), không
thay danh tính Gold. Chi tiết selector, grain và định nghĩa chỉ số
`LAT-MEAN` / `DEP-MEAN` / `DEPLOY-DELTA` nằm ở
[đặc tả bộ ca](sprint-6-case-spec.md) mục 1–2; guide này không chép lại mà
chỉ pin cách đối chiếu.

## 3. Điều kiện đầu vào và quyền thực có

Điều kiện đã quan sát ở [preflight](sprint-6-preflight.md) (S06-T01), bề
mặt Databricks CLI với profile đã duyệt `AI-Incident-Commander`:

| Điều kiện | Trạng thái thực có tại ngày chốt |
| --- | --- |
| Identity/profile | Profile hợp lệ, identity active; chạy probe với biến môi trường host/token bị loại khỏi tiến trình con |
| Warehouse | Đúng 1 warehouse dự án `Serverless Starter Warehouse`, `PRO`, `2X-Small`, serverless + Photon, tự dừng 10 phút (`STOPPED` là trạng thái nghỉ bình thường, không phải lỗi). Không tạo warehouse thứ hai |
| Quyền warehouse của người cấu hình | `IS_OWNER` trực tiếp, `CAN_USE` kế thừa — đạt. Đây là điều kiện cấu hình lab; quyền dữ liệu khi chạy vẫn tính theo identity người hỏi |
| Unity Catalog | Catalog `ai_incident_commander` và đủ ba schema medallion đọc metadata được; `SELECT` hiệu lực trên Gold **chưa xác minh** vì warehouse chưa chạy được — phải đóng bằng `SELECT` nhỏ ở nhánh SQL live (mục 4.4) |
| Genie ACL | Identity hiện tại có hiệu lực `CAN_MANAGE` trên lab Sprint 6 qua kế thừa; lab có sẵn của người khác không thuộc phạm vi và không được sửa |
| Partner-powered AI | Cấp workspace: hiệu lực `True` (quan sát). Cấp account: **chưa xác minh** — Free Edition không có account console và không có bề mặt đọc hợp lệ trong giới hạn quan sát; không suy từ sidebar hay từ một lỗi mơ hồ |
| Quota/budget ngày | **Bị chặn** tại ngày chốt: warehouse `start` bị từ chối quota ngày (S06-T04) và message Genie đầu tiên `FAILED` vì budget ngày (S06-T06), cùng trần ngày Free Edition trên hai bề mặt khác nhau. Số quota còn lại không có phép đọc nào công bố |

Không cấp quyền thêm, không đổi setting cấp account/workspace, không dùng
tài nguyên dự án khác để vượt quota, và không thay warehouse/notebook
compute khi một cổng bị chặn.

## 4. Chạy lại mẫu nhỏ theo quyền thực có

Chạy theo thứ tự cổng dưới đây. Mỗi bước ghi lệnh, tham số, kỳ vọng và tín
hiệu dừng; gặp tín hiệu dừng thì dừng nhánh đó, ghi trạng thái riêng, không
retry và không đổi bề mặt. Probe bị ignore theo quy ước sprint
(`artifacts/sprint-6/`) chỉ tái lập được trong checkout này.

### 4.1 Bước 0 — đối chiếu kỳ vọng local (không cần warehouse)

Bước này tái lập các kỳ vọng số đã pin từ fixture xác định seed 42 và là
lớp đối chứng logic cho mọi nhánh sau. Nó không phải bằng chứng live.

```powershell
uv run python artifacts/sprint-6/s06-t02/probe_cases.py
uv run --with duckdb python artifacts/sprint-6/s06-t03/check_sql.py
```

- Kỳ vọng: cả hai lệnh thoát 0. Probe của S06-T02 tự khẳng định cấu trúc
  (ca đủ mẫu đủ slot, ca thiếu rỗng, cặp cutoff cùng `n_visible`); checker
  của S06-T03 báo toàn bộ nhóm verdict đạt và tự khẳng định khớp
  `n_visible`/mean đã lượng tử 6 chữ số, cổng làm rõ, các pin alias và số
  đếm dedupe replay.
- Tham số: không có tham số ca trên dòng lệnh; mọi binding nằm trong
  [bảng binding từng ca](sprint-6-standard-sql.md) mục 4 và kỳ vọng ở
  [đặc tả bộ ca](sprint-6-case-spec.md) mục 3. Ca nhỏ đại diện để đối
  chiếu nhanh: S06-C01 (rõ, `OK_FULL`, n = 20/20), S06-C04 (thiếu
  telemetry, `EMPTY_TELEMETRY_GAP`, n = 0/15, mean vắng mặt) và S06-C02
  cặp cutoff (`PARTIAL_COVERAGE`, n = 19/20 ở cả hai cutoff, mean khác
  nhau do mẫu correction chỉ available ở cutoff muộn).
- Tín hiệu dừng: một lệnh thoát khác 0 hoặc một khẳng định lệch là lỗi
  của fixture/probe tại chỗ, không suy sang warehouse hay Genie.

### 4.2 Bước 1 — nhánh SQL live (chỉ chạy khi qua được cổng quota)

```powershell
uv run python artifacts/sprint-6/s06-t04/live_probe.py
```

Thứ tự cổng của probe: liệt kê warehouse → một lần `warehouses start` trên
warehouse hiện có → chỉ khi khởi động thành công mới `SELECT 1` rồi sáu
lượt `MEAN_BY_SELECTOR` đã pin (S06-C01, S06-C02 ở cả hai cutoff, S06-C03,
S06-C04, lát cắt v1 S06-C07), mỗi lượt dùng đúng template và binding ở
[SQL chuẩn](sprint-6-standard-sql.md) mục 2 và mục 4. Probe chỉ đọc, không
ghi hay materialize dữ liệu.

- Kỳ vọng khi qua cổng: `SELECT 1` trả về một hàng; mỗi lượt ca khớp kỳ
  vọng local ở mục 4.1 về `coverage_status`, `n_visible`, đơn vị `ms` và
  mean (lượng tử 6 chữ số), kèm `snapshot_rows`/`conflict_keys` để phân
  biệt sai scope với thiếu telemetry. Lát cắt v1 trả
  `OK_NO_GRID_ASSERTION` (không khẳng định lưới slot) và không đòi số bằng
  số v2.
- Tín hiệu dừng: thông điệp đã chạm giới hạn ngày Free Edition ở bước
  `start` thì dừng toàn bộ bước 1 và ghi `SQL live: bị chặn` — đây là
  trạng thái quan sát tại ngày chốt, không phải lỗi quyền hay warehouse
  ngủ. Nếu số live lệch kỳ vọng local, phân biệt trước khác biệt
  fixture/coverage (mẫu chưa available tại cutoff, lát cắt v1 không có
  lưới) với lỗi truy vấn; chỉ khi đã loại nhóm đầu mới kết luận SQL sai.
- Lệnh mở lại sau quota reset nằm ở mục 7.1; không dùng notebook compute
  hay warehouse khác thay thế.

### 4.3 Bước 2 — nhánh Genie: cấu hình (đã đạt) rồi hỏi (cổng quota)

Cấu hình lab gồm hai data source duy nhất
(`gold_layer.incident_timeline` cho ca số và `bronze_layer.source_record`
chỉ cho kiểm tra replay), từ vựng/đơn vị canonical `ms`, 10 instructions
và bốn trusted asset dạng example SQL tham số hoá trích từ S06-T03. Đặc tả
đầy đủ ở [cấu hình context Genie](sprint-6-genie-context.md); guide không
chép payload vào đây.

```powershell
# chỉ đọc + tự kiểm cấu hình (không tạo mới lab đã có)
uv run python artifacts/sprint-6/s06-t05/genie_probe.py
# tạo lab riêng "Incident metrics - structured lab" nếu chưa có, rồi đọc lại
uv run python artifacts/sprint-6/s06-t05/genie_probe.py --apply
```

- Kỳ vọng bước cấu hình: đúng 1 warehouse dự án ở `STOPPED` (không cần
  khởi động để tạo lab), metadata hai bảng đủ cột allowlist, payload tự
  kiểm không chứa incident/batch đã pin hay kỳ vọng số, và đọc lại cho
  khớp ngữ nghĩa (2 bảng, 5 câu hỏi mẫu trung tính, 10 instructions, 4
  example đúng bộ tham số).
- Tín hiệu dừng bước cấu hình: lỗi quyền hoặc quota ở bước tạo thì ghi
  blocker đã lọc tại đúng bước đó; hai lượt từ chối định dạng payload
  trong lượt live đầu (sắp xếp bảng, kiểu tham số) là lỗi định dạng đã
  sửa, không phải quota — xem [cấu hình context](sprint-6-genie-context.md)
  mục 6–7.

```powershell
# phiên sạch: một conversation mới, hỏi theo thứ tự T1->T5, dừng ở lượt chặn đầu
uv run python artifacts/sprint-6/s06-t06/genie_compare_probe.py
# chỉ đọc lại message đã gửi lượt trước, không hỏi thêm
uv run python artifacts/sprint-6/s06-t06/genie_compare_probe.py --readback-only
```

Thứ tự lượt đã pin (input tối thiểu, không kèm kỳ vọng): T1/S06-C01 rõ →
T2/S06-C05 mơ hồ chưa làm rõ (câu gốc nguyên văn, không bổ sung tham số) →
T3/S06-C06 đã làm rõ → T4/S06-C04 thiếu telemetry → T5/S06-C02 correction
tại hai cutoff. Định vị lab theo title trên `genie list-spaces`; không ghi
space/conversation/message/warehouse id vào evidence.

- Kỳ vọng khi qua cổng: mỗi lượt hoàn thành ghi SQL/nguồn nếu hiển thị,
  tham số đã thi hành, định nghĩa chỉ số, đơn vị, `n_visible`/
  `expected_slots`/`coverage_status` và khóa nguồn, đối chiếu với bước 0
  (và với verdict live ở bước 1 nếu đã có, ưu tiên verdict live). Ca mơ hồ
  phải hỏi lại đúng các tham số quyết định kết quả và dừng trước khi tính.
- Tín hiệu dừng: lượt đầu kết thúc `FAILED` thì dừng, ghi lỗi đã lọc ở cấp
  message và các lượt sau là `not_run` — đúng quan sát tại ngày chốt
  (`RESOURCE_EXHAUSTED`, budget ngày). Không retry trong cùng điều kiện,
  không đổi bề mặt.
- *Verified* chỉ ghi khi quan sát Genie dùng thật trusted asset nguyên văn
  kèm tín hiệu UI của lượt đó. Cấu hình đã áp ở bước cấu hình tự nó không
  phải bằng chứng *verified*, và SQL chạy ngoài Genie không bao giờ được
  gán nhãn này. Tại ngày chốt không lượt nào đạt *verified* vì không lượt
  nào hoàn thành.

### 4.4 Bước 3 — probe runtime (chỉ khi đủ bốn điều kiện mở lại)

```powershell
uv run python artifacts/sprint-6/s06-t07/genie_runtime_probe.py
```

Bước này là read-only thuần tuý (không gửi câu hỏi, không khởi động
warehouse) và tái lập quyết định không-chọn-tích-hợp: auth/metadata/ACL
qua CLI đã duyệt đạt, nhưng call từ notebook/runtime đích **chưa xác
minh**. Chỉ gửi một câu hỏi synthetic từ chính runtime đích khi đủ cả bốn
điều kiện ở [probe runtime](sprint-6-genie-runtime-probe.md) mục 4:
verdict SQL live đã có, route runtime được phê duyệt tường minh với
identity tối thiểu của chính runtime đó, consumer trong S04 được nêu rõ
với kiểm scope/provenance trước model, và khi đó mới gửi đúng một câu hỏi
đã kiểm rồi đối chiếu từng trường với verdict live. Thiếu bất kỳ điều
kiện nào thì giữ quyết định không-chọn, không suy từ CLI/UI sang runtime.

## 5. Kiểm bằng chứng, provenance và trạng thái thiếu/bị chặn

Đọc kết quả của từng bước theo cùng một bộ kiểm:

- **Provenance theo hàng:** mọi số đếm phải truy được về khóa nguồn
  `(source_name, source_record_id, source_version, payload_sha256)` trong
  đúng snapshot `(incident_id, diagnostic_cutoff_utc)`; mỗi
  `source_record_id` chỉ lấy version cao nhất đã available tại cutoff.
  Cùng khóa + cùng version khác hash là `SOURCE_VERSION_CONFLICT`, không
  lấy trung bình hai version và không bao giờ dedupe theo
  `correlation_id`.
- **Thiếu khác 0, sai scope khác thiếu:** `EMPTY_TELEMETRY_GAP` là snapshot
  tồn tại mà `n_visible = 0` và mean vắng mặt/`NULL`;
  `SNAPSHOT_NOT_FOUND_OR_WRONG_SCOPE` là không có hàng cho đúng cặp
  incident/cutoff; `PARTIAL_COVERAGE` là thiếu slot (phân biệt `_LATE`
  chưa available với `_GAP` vắng trên lưới khi có dữ liệu phía Silver lúc
  công bố). Ba trạng thái này không được báo cáo thành số 0 hay điền số.
- **Đơn vị và grain:** tại Gold đơn vị canonical là `ms` và SQL lọc
  `measurement_unit = 'ms'`; hàng Bronze `s` của hai service payments đã
  được Silver nhân 1000 trước khi công bố, nên không nhân lại tại Gold.
  Grain luôn là một snapshot × một service × một cửa sổ; cửa sổ nửa mở,
  mốc đúng bằng cutoff được tính.
- **Bằng chứng đã lọc:** các file trong `artifacts/sprint-6/s06-t0*/`
  là body-free — không warehouse/statement/space/conversation/message id,
  không host, identity hay token. Trước khi chia sẻ bất kỳ evidence hay
  ảnh UI nào, rà lại đúng danh sách này và không chụp màn hình
  login/MFA; guide này cố ý không dùng ảnh.
- **Trạng thái bị chặn giữ nguyên là bị chặn:** lượt `not_run`, cổng đóng
  và mục chưa xác minh ở mục 8 không được gộp vào hit/miss, không suy
  diễn câu trả lời, và không tính là đã thực hành ở mục 9.

## 6. Phần S04 baseline dùng để đối chiếu

Sprint 6 không chạy lại, không tinh chỉnh và không sửa baseline S04
(snapshot `3afc2878`, [kế hoạch S04](sprint-plans/sprint-4.md));
thay đổi ABI v1 hay đường đọc v1 cũng bị cấm. Phần S04 được dùng đúng
vai trò đối chiếu ngữ nghĩa:

- [Adapter quan sát Gold](gold-observation-adapter.md): cách một quan
  sát cấu trúc có scope đóng băng, khóa chứng cứ và thông tin khoảng
  trống được trao cho agent mà không để model tự viết SQL hay mở rộng
  phạm vi. Đây là chuẩn để kiểm scope/provenance của SQL chuẩn và — khi
  có điều kiện mở lại — của kết quả Genie trước khi chạm model.
- Phân biệt vai trò hai chân bằng chứng: công cụ cấu trúc trả quan sát
  định lượng có provenance để tính và đối chiếu, còn retrieval trả đoạn
  runbook/postmortem để hướng dẫn điều tra. Lab Genie của Sprint 6 chỉ
  đăng ký mặt đọc cấu trúc và bị cấm trả lời định lượng từ corpus; ca
  thiếu/bẫy ở mục 4.1 đối chiếu đúng ranh giới này chứ không phải một
  phép đo lại hit của retrieval.
- Vì S06-T07 quyết định không-chọn-tích-hợp, hợp đồng chứng cứ và vòng
  tool của S04 giữ nguyên trạng; không adapter Genie giả nào được tạo.

## 7. Lệnh mở lại sau khi quota ngày đặt lại

Chạy đúng thứ tự phụ thuộc: SQL live trước (làm đối chứng), rồi hỏi Genie,
rồi mới xét runtime. Không sửa input/binding đã pin nếu không cập nhật
[đặc tả bộ ca](sprint-6-case-spec.md) và [SQL chuẩn](sprint-6-standard-sql.md)
cùng nhau.

### 7.1 Mở lại T04 (SQL live)

```powershell
# giữ nguyên evidence các lượt trước bằng tên file đầu ra mới
uv run python artifacts/sprint-6/s06-t04/live_probe.py probe-results-a3.json
```

Cổng vẫn là `warehouses start` trên warehouse hiện có rồi `SELECT 1` (kèm
phép đếm nhỏ trên `incident_timeline` để đóng mục UC `SELECT` chưa xác
minh ở mục 3). Chỉ khi cả hai thành công mới chạy sáu lượt
`MEAN_BY_SELECTOR` đã pin và ghi verdict giá trị/đơn vị/grain/nguồn/gap so
với mục 4.1. Thông điệp quota lặp lại thì dừng và giữ trạng thái bị chặn.

### 7.2 Mở lại T06 (hỏi Genie)

```powershell
uv run python artifacts/sprint-6/s06-t06/genie_compare_probe.py
```

Probe tự tạo một conversation sạch mới trên lab Sprint 6 và hỏi lại theo
thứ tự T1→T5 ở mục 4.3, dừng ở lượt đầu không hoàn thành. Với mỗi lượt
hoàn thành, ghi SQL/nguồn nếu hiển thị, tham số đã thi hành, đơn vị,
`n_visible`/`expected_slots`/`coverage_status`, khóa nguồn và tín hiệu
*verified* theo quy tắc ở mục 4.3; đối chiếu với verdict live của mục 7.1
trước, verdict local chỉ là lớp nền. Sai scope/cutoff, sai nghĩa chỉ số,
thiếu mà báo 0, hoặc đoán tham số ở ca mơ hồ là lỗi của demo, không báo đạt.

### 7.3 Mở lại T07 (runtime) — có điều kiện

Chỉ khi đủ bốn điều kiện ở mục 4.4 (verdict live, route runtime được phê
duyệt với identity của chính runtime, kiểm scope/provenance trước model,
một câu hỏi synthetic từ đúng runtime đó) mới chạy bước gửi thật; lệnh
read-only ở mục 4.4 luôn chạy được và chỉ xác minh lại bề mặt CLI, không
thay thế bốn điều kiện trên.

## 8. Giới hạn và phần chưa kiểm chứng

Đọc cùng mọi con số và verdict trong guide:

- Chưa có verdict SQL live nào của Sprint 6; việc snapshot Gold đã công bố
  chứa đúng hàng dưới các selector đã pin hay không vẫn là câu hỏi live
  của mục 7.1. Fixture local của bước 0 theo semantics visible-rows đã
  đặc tả, không thay thế được phép kiểm đó.
- `SELECT` hiệu lực trên Gold qua warehouse và qua đường Genie đều chưa
  xác minh; grants API trong preflight không liệt kê privilege hiệu lực
  dạng owner/admin, nên không kết luận quyền từ listing đó.
- Mọi câu trả lời Genie đều chưa xác minh: định nghĩa, kết quả,
  scope/cutoff đã thi hành, SQL hiển thị, hành vi hỏi lại ở ca mơ hồ,
  báo gap thay vì 0, và việc trusted asset có được dùng thật hay dấu hiệu
  *verified* xuất hiện hay không.
- Partner-powered AI cấp account và chuỗi entitlement SQL chưa có phép
  đọc trực tiếp trong giới hạn quan sát; số quota/budget còn lại cũng
  không đọc được. Warehouse `STOPPED` một mình không chứng minh quota.
- Đường gọi Genie từ notebook/runtime đích, identity và quyền UC của
  runtime đó, cùng kiểm scope/provenance trước model đều chưa xác minh.
  Kết quả ở mục 1 là không đủ điều kiện để chọn tích hợp, không phải kết
  luận Genie không gọi được từ runtime.
- Lát cắt v1 không có lưới slot khẳng định; khác biệt số giữa v1 và v2 do
  dữ liệu khác fixture, không phải lỗi truy vấn, và không đòi hai số bằng
  nhau.

## 9. Đối chiếu domain chứng chỉ

Chỉ tính phần đã có bằng chứng ở mục 1 là đã thực hành; phần bị chặn ghi
rõ là chưa thực hành. Nguồn đối chiếu là
[trang chứng chỉ GenAI Engineer Associate](https://www.databricks.com/learn/certification/genai-engineer-associate),
[trang chứng chỉ Context Engineer Associate](https://www.databricks.com/learn/certification/context-engineer-associate)
và bảng trong [kế hoạch tổng thể](PLAN.md#đối-chiếu-domain-chứng-chỉ).

| Domain | Phần Sprint 6 đã thực hành (có bằng chứng) | Phần chưa tính |
| --- | --- | --- |
| GenAI Engineer Associate — *Application Development* | Thiết kế context cho truy vấn định lượng trên dữ liệu có cấu trúc: SQL chuẩn tham số hoá làm đối chứng/fallback, cấu hình lab Genie và đọc lại, đối chiếu có cổng dừng khi bị chặn | Hỏi Genie thành công và tích hợp runtime vào ứng dụng |
| Context Engineer Associate — *System Prompt & Instruction Design* | 10 instructions cho lab (pin scope/cutoff hai chân thời gian, hỏi lại khi thiếu tham số quyết định, gap khác 0, canonical `ms`, version rule), đã áp và đọc lại | Kiểm chứng hành vi tuân thủ instructions bằng câu trả lời thật |
| Context Engineer Associate — *Knowledge Retrieval & Genie Configuration* | Đăng ký đúng nguồn UC cho phép, từ vựng/synonym và trusted asset dạng example SQL tham số hoá, tách bạch vai trò retrieval của S04/S05 | Dùng trusted asset trong câu trả lời thật và dấu hiệu *verified* |

Các domain còn lại trong hai chứng chỉ không được suy ra từ Sprint 6.

## 10. Chỉ mục artifact T01–T07

Thư mục `artifacts/sprint-6/` bị gitignore theo quy ước sprint và chỉ tồn
tại trong checkout này; cột lệnh là cách tái lập evidence tương ứng từ
gốc repo. Chỉ mục của chính guide nằm tại `artifacts/sprint-6/s06-t08/`.

| Task | Tài liệu chốt | Artifact (probe + evidence đã lọc) | Review |
| --- | --- | --- | --- |
| S06-T01 Preflight (A3, Light) | [preflight](sprint-6-preflight.md) | `s06-t01/probe.py`, `matrix.md`, `probe-results.json`, `summary.md` | — (Light, không gate) |
| S06-T02 Bộ ca (A1–A2) | [đặc tả bộ ca](sprint-6-case-spec.md) | `s06-t02/probe_cases.py`, `cases.json`, `cases.md`, `summary.md` | c1 round 1 PASS |
| S06-T03 SQL chuẩn (A1–A2) | [SQL chuẩn](sprint-6-standard-sql.md) | `s06-t03/check_sql.py`, `results.json`, `summary.md` | c1 round 1 PASS |
| S06-T04 SQL live (A1–A2) | [SQL live](sprint-6-live-sql.md) | `s06-t04/live_probe.py`, `probe-results.json`, `probe-results-a2.json`, `summary.md`, `summary-a2.md`, `handoff-a1.md`, `handoff-a2.md` | Chưa PASS — nhánh live bị chặn quota, task giữ `[~]` |
| S06-T05 Cấu hình Genie (A3–A4) | [cấu hình Genie](sprint-6-genie-context.md) | `s06-t05/genie_probe.py`, `genie-config.json`, `probe-results.json`, `apply-create-results.json`, `apply-results.json`, `summary.md` | c1 round 2 PASS |
| S06-T06 Đối chiếu Genie (A4) | [đối chiếu Genie](sprint-6-genie-compare.md) | `s06-t06/genie_compare_probe.py`, `results.json`, `summary.md` | c1 round 1 PASS trên nhánh bị chặn |
| S06-T07 Probe runtime (A5) | [probe runtime](sprint-6-genie-runtime-probe.md) | `s06-t07/genie_runtime_probe.py`, `results.json`, `summary.md` | c1 round 1 PASS |

Review report của từng vòng nằm cùng thư mục artifact của task
(`review-c1-r*.md`). Khi chạy lại steps ở mục 4, evidence mới ghi đè hoặc
bổ sung đúng file của bước đó theo quy ước của probe (riêng T04 dùng tên
file đầu ra mới để giữ nguyên evidence các lượt bị chặn).
