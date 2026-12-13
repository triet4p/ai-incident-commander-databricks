# Hướng dẫn tái tạo Sprint 7 — Memory với checkpoint xuyên phiên (Lakebase)

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Checkpoint mới phải do session điều tra thật trên Databricks sinh và được đúng runtime Databricks đọc lại. Cấm tạo từ fixture, dùng driver/harness local để thay đường notebook hoặc bơm checkpoint cũ. Xem [luật hiện hành](../.agents/rules/execution-evidence.md) và [chốt baseline S09](../artifacts/sprint-9/t13-close/closeout.md) (ma trận gate + lệnh mở lại từng nhánh).

Hồ sơ ghi lại phiên bản hợp đồng và đường nghiệm thu cũ: fixture/harness local
rồi kiểm riêng lab `s07-memory-lab` với checkpoint A v1. TTL và identity trong
hồ sơ chỉ có giá trị cho lượt đó. Mọi tuyên bố đối chiếu với bằng chứng đã lọc của
S07-T01..S07-T07 (nhánh local, blocked-live lịch sử, drill và các đợt
live); guide là bản tổng hợp — lượt chạy mẫu c2 (bốn lệnh local khớp
pin + một lệnh đọc live trong TTL) được ghi riêng ở
`artifacts/sprint-7/s07-t08/rerun-results.md`, không phải bằng chứng
live mới thay các đợt đã review.

Ranh giới xuất bản của guide: không secret/token/DSN, không body
corpus/runbook/transcript, không nhãn/ground truth/ca riêng, không định
danh workspace/endpoint không cần thiết (chỉ tên lab tự chọn
`s07-memory-lab` và các alias/hash synthetic đã công bố), và không ảnh
login/MFA. Các lệnh live ở mục 4.4 là lệnh đã thực thi trong đợt live
(có evidence tương ứng trong bảng mục 1); sau TTL chúng chỉ còn tái
lập được sau khi có checkpoint tươi theo mục 8.2 — kết quả kỳ vọng ở
đó là đối chiếu, không phải quan sát mới.

Nhãn trạng thái dùng xuyên suốt, giữ nguyên từ các task trước:

- `quan sát`: phép kiểm thật đã chạy trên workspace/fixture này, có bề
  mặt và bằng chứng đã lọc.
- `công bố`: giới hạn hoặc hình dạng API do Databricks công bố trong tài
  liệu chính thức.
- `chưa xác minh`: chưa có phép kiểm nào xác nhận được.
- `đóng tại G1` (lịch sử): trạng thái trước ngày 2026-12-12 khi chưa
  có project nào nhìn thấy được (mục 3); kể từ khi lab duy nhất được
  tạo theo ủy quyền riêng, nhãn này chỉ còn áp cho evidence lịch sử
  T01/T04-blocked/T07 cũ, không còn là verdict hiện hành.

## 1. Verdict riêng từng bề mặt (đọc trước khi chọn nhánh)

Các bề mặt không gộp chung một verdict. Trạng thái tại ngày chốt
2026-12-12 như sau:

| Bề mặt | Verdict | Bằng chứng chốt |
| --- | --- | --- |
| Identity/profile + entitlement CLI (G0) | **Đạt cho đường CLI**; identity của notebook runtime đích **chưa xác minh** | S07-T01: profile đã duyệt hợp lệ + mặc định (cloud aws), identity active thuộc `admins`/`users`, entitlement CLI quan sát được |
| Project Lakebase lab truy cập được (G1) | **Mở** — đúng 1 project lab `s07-memory-lab` được tạo ngày 2026-12-12 theo ủy quyền riêng của chủ dự án; `count=0` là trạng thái lịch sử trước mốc tạo | Lịch sử: S07-T01/T04-blocked/T07 cũ thấy 0 project trên các bề mặt đã kiểm. Hiện hành: S07-T04-live PASS c1r1 — tạo 1 project, `project_count=1`, không tạo project thứ hai |
| Metadata + kết nối/đọc-ghi lab (G2–G3) | **Mở cho đường profile CLI + driver `psycopg` từ máy local**; identity/retrieval của notebook runtime đích **chưa xác minh**; đường `databricks psql` **chưa kiểm** (máy thiếu `psql` client) | S07-T04-live: `gate_g2_open=true` (1 branch/1 endpoint/database/1 role), `SELECT 1` qua `psycopg` đạt; `pg_version` không đọc được qua CLI shape hiện tại (gap đã khai) |
| Hợp đồng checkpoint (đặc tả + ví dụ) | **Đạt** (PASS c1 round 2) | S07-T02: `spec.md` + `verify_example.py` 13/13; schema đóng 22 trường, khóa `(namespace_alias, incident_id)` + version tăng dần, TTL nửa mở, cap/thứ tự chọn tường minh |
| Harness local (store/read trên fixture) | **Đạt** (PASS c1 round 1) | S07-T03: 16/16 ca khớp kỳ vọng đặt trước, deterministic 3 lần chạy (sha `f1d3de63…1bc6`) |
| Drill dừng–tiếp tục hai tiến trình local | **Đạt nhánh local** (PASS c1r1) | S07-T04: tiến trình ghi → tiến trình đọc mới qua reader gates thật, 12/12 check, tamper một byte cho `STALE/PROVENANCE_MISMATCH`; không phải bằng chứng Lakebase |
| Ghi/đọc live hai phiên qua Lakebase (A3 live) | **Đạt live** (PASS c1r1) | S07-T04-live: phiên A ghi/commit checkpoint A v1 (`chk1_4d88a19b…920d`), phiên B là tiến trình mới đọc lại đúng hàng (9/9 kiểm, hash lưu = tái tính, `OPEN` giữ nguyên); TTL tới `2026-12-13T08:58:23Z` |
| Continuation từ record live qua delivery seam | **Đạt trong ranh giới đã khai** (PASS c1r1, 29/29) | S07-T04-live/continuation: fetch `SELECT`-only trong TTL → đủ gates harness thật trên bytes đã fetch (`FOUND_FRESH`) → ref `ev-synthetic-a` `REVALIDATED` → citation tươi vào registry local mới → chọn bước tiếp tục; envelope/registry/seam chạy local trên bản fetch, không phải notebook runtime đích hay dispatcher retrieval live |
| Negative control cách ly incident (A4) | **Đạt nhánh local** (PASS c1r1) **và đạt live** (PASS c1r1) | Local S07-T05 + live S07-T05-live: positive A `FOUND_FRESH`; B cùng environment/service đọc trước khi có hàng là `ABSENT` nạp 0 trong khi A hiện diện; ghi 1 hàng B không đổi A (version/hash/canonical/số hàng); quét 15 token chi tiết A trong kết quả B cho 0 |
| Context budget lượt resume (A5) | **Đạt nhánh local** (PASS c1r1) **và đạt live trong phạm vi đã khai** (PASS c1r1) | Local S07-T06 + live S07-T06-live: memory live 1336 byte/474 token tham chiếu, cộng thêm +1016/+374 so với no-memory 320/100; full-history live chỉ là analog local (không phải tiết kiệm live); token là thước tham chiếu `cl100k_base`, không phải usage của model đích |
| Pha kết nối ấm (A5 phần pha ấm) | **Đã đo trên endpoint lab thật** (Light, không review gate) | S07-T07-live: endpoint `ACTIVE` trước/sau đo (timeout hiệu lực quan sát `86400s`); trên cùng checkpoint A, 3 lần lặp cùng `FOUND_FRESH`/hash; connect 3666/1267/1238 ms, truy vấn 244/233/1315 ms, chọn phía client <1 ms mỗi lần; resolve control-plane 5981 ms ghi riêng |
| Pha kết nối lạnh | **Chưa xác minh** — chưa có kết nối lạnh nào được quan sát | S07-T07-live: endpoint mới tạo, chưa suspend tự nhiên trong khung đo, không ép suspend/đổi cấu hình; checkpoint A hết tươi trước mốc suspend đầu tiên có thể (mục 8.3) |

Hệ quả: phần đã thực hành thật gồm preflight, đặc tả/harness local,
drill hai tiến trình local, và — trên lab thật qua đường profile CLI +
`psycopg` — tạo project lab, ghi/đọc checkpoint hai phiên, negative
control live, đo ngân sách live trên record tối thiểu, continuation
trên bytes đã fetch (seam local), cùng pha kết nối ấm. Phần vẫn chưa
xác minh: identity/retrieval của notebook runtime đích và dispatcher
live, pha lạnh, đường `databricks psql`, RLS/quyền native ngoài phép
ghi/đọc append-only đã quan sát, các ca sai-scope cùng incident và
ghi B v2 ở live (chỉ có bằng chứng local), và usage của model đích.
Mục 8 nay là lệnh mở lại **sau TTL** từ lab đã có (tạo checkpoint
tươi) và điều kiện đo pha lạnh — không còn là lệnh mở G1 lần đầu.

## 2. Danh tính đóng băng đối chiếu trước mọi bước

Đối chiếu các hằng số này trước khi chạy bất cứ nhánh nào; lệch một hằng
là lệch phạm vi bằng chứng, dừng và kiểm lại thay vì chạy tiếp.

| Hạng mục | Giá trị đã đóng băng |
| --- | --- |
| Baseline S04 đối chiếu | snapshot `3afc2878` (mục 7) |
| Freeze bộ case fleet-v2 (S05) | `cc407677838b52976be264bfcebe294c62aff3860df6700a4690c4a6e7c52ac1` |
| Corpus snapshot | `90d6c2d951c5f1dc649609e8748f708c0f5fb8efafd58913506251df6c64f25f` |
| HEAD tại ngày chốt T02 | `55b7e16698ca4be9d697a0657c1ee2693e0ef1b1eadb84616872b38b4983d510` |
| Contract versions đọc được | `checkpoint-v1` · `investigation-scope-v1` · `checkpoint-select-v1` |
| Scope A (fixture) | incident/env/service synthetic-a; `scope_sha256=sc1_7e25b7cc…d2a` |
| Scope B (fixture) | chỉ khác incident + investigation so với A; `scope_sha256=sc1_a0f6c9a8…6b5` |
| Checkpoint A (fixture T03) | `record_sha256=chk1_823598b4…d322`; payload canonical 13953 byte; created `2026-01-01T06:05:00Z`, TTL 86400 s, expires `2026-01-02T06:05:00Z` |
| Ví dụ tối thiểu T02 | `record_sha256=chk1_c8877eae…ed8a`; payload 2639 byte; 13/13 kiểm đạt |
| Lab Lakebase (live) | đúng 1 project `s07-memory-lab` (tạo 2026-12-12 theo ủy quyền riêng; không tạo project thứ hai); schema/bảng lab do task tự tạo: `checkpoint_lab.checkpoint_records_v1` |
| Checkpoint A live | khóa `lab-checkpoint`/`incident-synthetic-a` v1; `record_sha256=chk1_4d88a19b…920d`; canonical 1855 byte (sha256 `125471f6…7fddb`); 1 ref + 1 giả thuyết `OPEN`; created `2026-12-12T08:58:23Z`, TTL 86400 s, expires `2026-12-13T08:58:23Z` |
| Checkpoint B live | khóa `lab-checkpoint`/`incident-synthetic-b` v1 (chỉ khác incident + investigation so với A); `record_sha256=chk1_9a5a05f4…3547b6`; `scope_sha256=sc1_a0f6c9a8…5296b5`; TTL pin 86400 s từ lượt ghi `2026-12-12T09:06:30Z` |
| Endpoint lab (pha) | `suspend_timeout_duration=86400s` đọc được trên bề mặt status của chính endpoint này; `current_state=ACTIVE` tại mọi mốc đo ấm của S07-T07-live; chưa có quan sát suspend nào |

Khóa checkpoint là `(namespace_alias, incident_id)` + `checkpoint_version`
tăng dần nguyên (không session-ID): ghi version `N+1` phải khai
`expected_current_version = N`, insert-only, không UPDATE tại chỗ lên
hàng cũ. `scope_sha256` là `sc1_` + SHA-256 của canonical JSON đúng 17
trường `InvestigationScope.mapping()` của S04; namespace/ranh giới quyền
do runtime tin cậy xác lập, không suy từ câu hỏi/model/record đọc được.

Artifact của Sprint 7 nằm trong `artifacts/sprint-7/` (gitignore theo
quy ước sprint) và **không tự có trong checkout mới**. Cách lấy harness
để chạy lại: lấy trọn thư mục task tương ứng từ checkout gốc này (hoặc
theo chỉ mục mục 11), giữ nguyên cấu trúc anh em `s07-t03/` cạnh
`s07-t05/`/`s07-t06/` và `s07-t04-live/` cạnh `s07-t05-live/`/
`s07-t06-live/`/`s07-t07-live/` vì các script import fixture/reader/
helper kết nối của nhau bằng đường tương đối; chạy từ gốc repo. Chạy
lại sẽ ghi đè `results.json` cạnh script — nội dung deterministic nên
hash phải khớp pin ở mục 4, đó chính là phép kiểm tái lập (riêng các
script live ghi mốc fetch mới trong TTL; xem mục 11).

## 3. Điều kiện đầu vào và quyền thực có

Điều kiện đã quan sát ở preflight S07-T01 (`matrix.md`,
`probe-results.json`), bề mặt Databricks CLI với profile đã duyệt
`AI-Incident-Commander`. Thứ tự cổng của Sprint 7:

| Cổng | Trạng thái thực có tại ngày chốt |
| --- | --- |
| G0 identity/profile | Đạt cho đường CLI: profile hợp lệ + mặc định, identity active; chạy probe với biến môi trường host/token bị loại khỏi tiến trình con. Identity runtime đích chưa xác minh |
| G1 project lab | Lịch sử trước 2026-12-12: **đóng**, `postgres list-projects` = 0 ở cả bốn bề mặt đã kiểm. Hiện hành: **mở** — đúng 1 project lab `s07-memory-lab` được tạo theo ủy quyền riêng, sau đó mọi phép kiểm đều thấy `count=1` |
| G2 quyền/metadata lab | **Mở:** 1 branch, 1 endpoint (`host_present`/`status` có mặt), database hiện diện, 1 role; `pg_version` không đọc được qua CLI shape hiện tại (gap đã khai, không chặn G3 vì kết nối thật đã quan sát) |
| G3 kết nối + quyền đọc/ghi | **Mở cho đường profile CLI + driver `psycopg`:** `SELECT 1` đạt, ghi v1 append-only và đọc lại hai phiên đạt. Từ **notebook runtime đích**: chưa xác minh. Máy local thiếu `psql` client nên đường `databricks psql` chưa kiểm |
| Scale-to-zero/idle | Timeout hiệu lực **quan sát được** trên endpoint lab: `86400s`; endpoint ở `ACTIVE` tại mọi mốc đo ấm. Sự kiện suspend thật **chưa xác minh** (chưa xảy ra trong khung đo) |
| Quota | Việc tạo đúng 1 project lab đã thành công trong đợt T04-live; quota còn lại không đọc được qua bề mặt nào và không suy là nguyên nhân của bất kỳ trạng thái nào |

Không tạo thêm project/branch/endpoint/database/role/catalog/schema/
table/grant nào khi chưa được duyệt riêng; không đổi setting; không
mint credential; không thử bypass hay đổi identity rộng hơn; không đổi
sang warehouse/backend khác để tuyên bố cùng một kết quả. Lượt tạo lab
và các phép ghi tối thiểu trong mục 4.4 đều nằm trong ủy quyền riêng
2026-12-12 đã ghi ở T04-live/T05-live; ghi checkpoint lượt mới sau
TTL (mục 8.2) cần ủy quyền riêng mới, không tự suy từ ủy quyền cũ.
Khi một cổng cụ thể đóng (vd hết TTL, endpoint chưa suspend), nhánh
giao là đặc tả + fixture local + các số live đã có kèm điều kiện đo —
không dựng output, trace hay số đo live giả.

## 4. Chạy lại mẫu nhỏ theo trình tự phiên sạch (cả hai nhánh)

Chạy theo thứ tự cổng dưới đây. Mỗi bước ghi lệnh, tham số, kỳ vọng và
tín hiệu dừng; gặp tín hiệu dừng thì dừng nhánh đó, ghi trạng thái
riêng, không retry và không đổi bề mặt. Nhánh local (4.1–4.3) không cần
Lakebase và tái lập được bất cứ lúc nào. Nhánh live (4.4) chạy trên lab
đã mở `s07-memory-lab` và chỉ còn tái lập được **trong TTL của record**
(`2026-12-13T08:58:23Z` với checkpoint A v1 hiện hành); hết TTL phải
tạo checkpoint tươi theo mục 8.2 trước. Một lượt mẫu của trình tự này
đã được chạy lại thật từ phiên sạch khi chốt guide c2 (bốn lệnh local
khớp pin byte-identical + lệnh `live.py read` trong TTL cho
`ok=true`; kết quả đã lọc ở
`artifacts/sprint-7/s07-t08/rerun-results.md`).

### 4.1 Bước 0 — đối chiếu hợp đồng local (không cần Lakebase)

Bước này tái lập đặc tả ví dụ tối thiểu của T02 và harness store/read
của T03 trên fixture synthetic đã pin ở mục 2. Nó là lớp đối chứng của
hợp đồng, không phải bằng chứng Lakebase.

```powershell
uv run python artifacts/sprint-7/s07-t02/verify_example.py
uv run python artifacts/sprint-7/s07-t03/harness.py
```

- Kỳ vọng: cả hai lệnh thoát 0. `verify_example.py` kiểm 13/13 (payload
  canonical 2639 byte ≤ cap 65536, giả thuyết `OPEN` mang sang) và in
  `scope_sha256=sc1_7e25b7cc…d2a`, `record_sha256=chk1_c8877eae…ed8a`
  của ví dụ tối thiểu. Harness T03 báo 16/16 PASS: ca tươi trong TTL
  nạp 14/16 ref đã tái kiểm + 3 `OPEN`; tại đúng `expires` là
  `STALE/EXPIRED` nạp 0; incident B cùng env/service là `ABSENT` nạp 0
  (khác `UNAVAILABLE/STORE_UNREACHABLE` khi store không tới được);
  `store_unchanged_after_all_reads=True`.
- Tham số: không có tham số ca trên dòng lệnh; mọi `read_at` dùng clock
  pin truyền vào, không đọc giờ hệ thống. `verify_example.py --write`
  mới sinh lại `example.json` cạnh script; chạy không cờ là kiểm thuần.
  Harness ghi lại `results.json` cạnh script — sha256 kỳ vọng
  `f1d3de6334b60208d76489a16034d91ce0f6493d53e2730af0725457d58a1bc6`,
  byte-identical qua các lần chạy.
- Tín hiệu dừng: một lệnh thoát khác 0, một ca lệch outcome/reason so
  với bảng ca của T03, hoặc hash lệch là lỗi của fixture/harness tại
  chỗ; không suy sang Lakebase.

### 4.2 Bước 1 — negative control cách ly (vẫn local)

```powershell
python artifacts/sprint-7/s07-t05/negative_control.py
```

Script dựng fixture store của T03 chứa checkpoint A rồi chạy positive
control, các ca âm tính read-only và chuỗi mutation-guard trên cùng
store đó; mọi cổng đọc dùng nguyên hàm của harness T03.

- Kỳ vọng: thoát 0, 10/10 ca khớp kỳ vọng đặt trước, lặp deterministic
  (`repetitions_identical=True`, digest không đổi qua 3 lần dựng store).
  Positive control A: `FOUND_FRESH`, 14 ref, 3 `OPEN`. Scope B cùng
  environment/service: `ABSENT` nạp 0 ở cả ba biến thể envelope (của A,
  của B, không envelope). Năm ca sai từng thành phần scope:
  `STALE` với reason riêng (`SERVICE/ENVIRONMENT/CUTOFF/SNAPSHOT/SCOPE_MISMATCH`),
  nạp 0, không lộ giá trị A. Mutation-guard: B ghi version 1 rồi 2
  không đổi version/hash/count của A; A đọc lại vẫn `FOUND_FRESH`.
  `results.json` sha256 kỳ vọng
  `8c1647ffdca58e6829f7bee3fdc3b0050d93c9cc4c79830c54cebbfe23499825`.
- Tín hiệu dừng: positive control hỏng thì các ca âm tính mất giá trị
  (không kết luận cách ly); A bị đổi sau thao tác khóa B là lỗi cách
  ly thật, dừng và ghi finding. Optimistic-concurrency phía writer
  không nằm trong API của `FixtureStore` và không được tuyên bố đã
  kiểm ở bước này.

### 4.3 Bước 2 — đo ngân sách context của lượt resume (vẫn local)

```powershell
python artifacts/sprint-7/s07-t06/measure_context_budget.py
```

Đo ba chế độ tại cùng một biên dựng input, cùng fixture/câu hỏi/context
nền/serializer canonical của repo: `resume-with-memory` (14 ref đã tái
kiểm + 3 giả thuyết `OPEN`), `no-memory` (chỉ nền) và `full-history`
chỉ đếm local, `sent_to_model=false` (toàn bộ 18 ứng viên + 4 giả thuyết
kể cả `CLOSED`, không qua cổng nào).

- Kỳ vọng: thoát 0, 11/11 check nội bộ PASS; in
  `resume_with_memory_bytes=11729 no_memory_bytes=320 full_history_local_bytes=12638`,
  `revalidated=14 dropped=2 orphaned_hyps=1`. `results.json` sha256 kỳ
  vọng `1632dc3aecc8ec436c1446b80926d99c69cce7239a11364e131cd0657e7fb53f`.
- **Bẫy phiên sạch quan trọng:** lệnh phải dùng `python` hệ thống có
  `tiktoken` 0.9.0. Chạy bằng `uv run python` trong môi trường thiếu
  `tiktoken` vẫn thoát 0 và các cột byte đúng, nhưng mọi cột token
  tham chiếu thành `null` — không được báo cáo số token khi cột null.
  Token ở đây là `cl100k_base` chạy local, chỉ là thước kích thước
  tham chiếu chung, không phải usage của model đích.
- Tín hiệu dừng: byte lệch pin, ref/hyp lệch số lượng giữ/loại, hoặc
  token null khi kỳ vọng có số là lỗi môi trường/phép đo tại chỗ; chỉ
  số memory/full-history trên fixture metadata này không suy ra cho
  transcript thật.

### 4.4 Bước 3 — nhánh live Lakebase trên lab đã mở (đã thực thi trong TTL)

Trình tự phiên sạch của nhánh này là một chuỗi tiến trình mới liên
tiếp: mỗi lệnh dưới đây là một tiến trình Python (và một kết nối) mới,
không dùng lại biến/transcript/ledger/cache của tiến trình trước.
Chỉ chạy khi record còn tươi (trước `2026-12-13T08:58:23Z` với
checkpoint A v1); hết TTL, cùng lệnh phải báo `STALE/EXPIRED` ở cổng
freshness — đó là hành vi đúng hợp đồng, không phải lỗi chạy lại, và
các số live không tái lập được nữa cho tới khi có checkpoint tươi
(mục 8.2).

Kiểm cổng hiện tại (read-only, control-plane; không lưu raw output —
chỉ ghi số đếm đã lọc):

```powershell
Remove-Item Env:DATABRICKS_HOST -ErrorAction SilentlyContinue
Remove-Item Env:DATABRICKS_TOKEN -ErrorAction SilentlyContinue
Remove-Item Env:DATABRICKS_WAREHOUSE_ID -ErrorAction SilentlyContinue
databricks -p AI-Incident-Commander postgres list-projects -o json
```

- Kỳ vọng hiện hành: thoát 0, đúng 1 project `s07-memory-lab`
  (`count=1`). Tín hiệu dừng: `count=0` hoặc project khác thì dừng
  toàn bộ nhánh live; không tự tạo project mới hay đổi identity để
  vượt cổng (tạo project là việc duyệt riêng, mục 3).

Ghi/đọc hai phiên (S07-T04-live) — `write` là phép ghi **một lần** cho
version 1, chạy lại nguyên si sẽ đụng khóa chính (đúng thiết kế
append-only); tái lập thường ngày chỉ chạy ba lệnh đọc/kiểm sau:

```bash
uv run --with "psycopg[binary]" python artifacts/sprint-7/s07-t04-live/live.py g2
uv run --with "psycopg[binary]" python artifacts/sprint-7/s07-t04-live/live.py g3
uv run --with "psycopg[binary]" python artifacts/sprint-7/s07-t04-live/live.py read
```

- Kỳ vọng: `g2` thấy đúng 1 project/1 branch/1 endpoint/database/1
  role; `g3` trả `SELECT 1 = 1` qua `psycopg`; `read` (tiến trình mới)
  cho `ok=true` với đủ 9 kiểm hợp đồng — version 1, `record_sha256`
  lưu = tái tính = `chk1_4d88a19b…920d`, scope khớp pin, giả thuyết
  `OPEN` giữ nguyên, `checkpoint_bytes_to_model=0`. Muốn ghi lượt mới
  phải nâng `checkpoint_version` có chủ đích theo mục 8.2, không chạy
  lại `write` nguyên si.

Negative control live (S07-T05-live) — lần chạy đầu theo đúng thứ tự
bốn pha, mỗi pha một tiến trình mới:

```bash
uv run --with "psycopg[binary]" python artifacts/sprint-7/s07-t05-live/negative_control.py positive
uv run --with "psycopg[binary]" python artifacts/sprint-7/s07-t05-live/negative_control.py negative
uv run --with "psycopg[binary]" python artifacts/sprint-7/s07-t05-live/negative_control.py write-b
uv run --with "psycopg[binary]" python artifacts/sprint-7/s07-t05-live/negative_control.py verify
```

- Kỳ vọng: `positive` A `FOUND_FRESH` 1 ref/1 `OPEN`; `negative` B
  trước khi có hàng là `ABSENT` nạp 0 trong khi A hiện diện cùng
  phiên, quét 15 token chi tiết A trong kết quả B cho 0; `write-b`
  ghi đúng 1 hàng B và A không đổi tuyệt đối; `verify` (chỉ đọc) khớp
  snapshot mutation-guard. Tái lập sau lần đầu chỉ chạy `positive` và
  `verify`; `negative` chạy lại sau khi B đã có hàng sẽ dừng ở mã 3,
  `write-b` chạy lại là no-op có kiểm chứng (`insert_performed=false`)
  — không ghi đè evidence đã nộp bằng các pha này.

Continuation từ record live (S07-T04-live/continuation):

```bash
uv run --with "psycopg[binary]" python artifacts/sprint-7/s07-t04-live/continuation/live_continuation.py
```

- Kỳ vọng trong TTL: `all_checks_met=true` (29/29) — fetch chỉ
  `SELECT` (hàng A + đếm hàng), đủ gates harness thật trên bytes đã
  fetch, ref `ev-synthetic-a` `REVALIDATED` (0 rớt), citation tươi
  đăng ký vào registry local mới khác citation đã lưu, bước tiếp tục
  chọn ref/giả thuyết `OPEN` còn dùng được; hai lần chạy liên tiếp
  khớp tuyệt đối ngoài đồng hồ fetch. Ranh giới giữ nguyên: envelope
  tươi dựng local từ định nghĩa nguồn synthetic đã pin của writer,
  không phải một lần `search_evidence` live hay notebook runtime đích.

Đo ngân sách live (S07-T06-live) — đúng môi trường đã chạy thành công
để nộp (Python 3.13 để có wheel `tiktoken==0.9.0`, cùng driver):

```bash
uv run --no-project --python 3.13 --with "psycopg[binary]" --with "tiktoken==0.9.0" \
  python artifacts/sprint-7/s07-t06-live/measure_live_context_budget.py
```

- Kỳ vọng trong TTL: exit 0, 23/23 check nội bộ PASS; memory live
  1336 byte/474 token tham chiếu (+1016/+374 so với no-memory 320/100);
  chỉ `SELECT`, không ghi gì vào lab, không gọi model. Sau TTL cùng
  lệnh phải báo `STALE/EXPIRED` (mục 5 liệt kê các probe cap đã kiểm
  trên bản sao của record live).

Đo pha ấm (S07-T07-live) — chỉ đọc, tự ghi trạng thái endpoint trước/
sau để đối chiếu trước khi đọc số lần lặp 1:

```bash
uv run --with "psycopg[binary]" python artifacts/sprint-7/s07-t07-live/measure_phases.py
```

- Kỳ vọng đợt đã đo: endpoint `ACTIVE` trước/sau, 3 lần lặp cùng
  `FOUND_FRESH` và cùng hash trên checkpoint A; connect (gồm bắt tay
  auth phía database) 3666/1267/1238 ms, truy vấn 244/233/1315 ms,
  chọn phía client <1 ms mỗi lần. Resolve control-plane + mint token
  một lần cho cả đợt (5981 ms) ghi riêng, không cộng vào số kết nối.
  Chạy lại sau khi endpoint đã suspend do idle tự nhiên thì lần lặp
  đầu mới là quan sát lạnh — phải đọc `endpoint_before_connect` trong
  `results.json` trước khi diễn giải (mục 8.3).
- Tín hiệu dừng chung của nhánh live: hết TTL (freshness báo cũ),
  lab không còn đúng như pin mục 2, positive control hỏng, hoặc
  verdict/hash lệch pin — dừng nhánh đó, ghi trạng thái riêng, không
  retry, không đổi bề mặt/identity, không suy số local thành live.

## 5. Bảng ngưỡng và kỳ vọng đối chiếu

Mọi ngưỡng dưới đây là cap kỹ thuật chốt trước khi chạy để kiểm reader
thực sự tôn trọng giới hạn; không phải SLA latency hay ngưỡng cải thiện
tỉ lệ (đây là mục tiêu nghiên cứu của kế hoạch, không phải gate).

| Hạng mục | Ngưỡng / quy tắc | Kỳ vọng quan sát (local) |
| --- | --- | --- |
| Payload canonical | ≤ 65536 byte | Đúng 65536 → `FOUND_FRESH`; 65537 → `STALE/PAYLOAD_TOO_LARGE`, nạp 0, báo gap (không truncate im lặng) |
| Số ref trong record | ≤ 16 | 17 ref → `STALE/INVALID_RECORD`; writer giữ 16 đầu theo thứ tự chọn, loại 2 ứng viên cuối (`REF_CAP_16`), không backfill khi ref khác rớt |
| Số giả thuyết | ≤ 8 mọi status | 9 giả thuyết → `STALE/INVALID_RECORD`, nạp 0 |
| Thiếu trường bắt buộc | mọi trường allowlist phải có | Xóa `hypotheses` → `STALE/INVALID_RECORD`, nạp 0; không nạp một phần im lặng |
| Statement giả thuyết | ≤ 280 ký tự (phía writer) | Reader chỉ bắt qua payload cap — giới hạn này không có cổng reader riêng (gap đã ghi ở T06) |
| TTL | nửa mở `[created, expires)` theo instant đã parse | `expires−1s` fresh; đúng `expires` → `STALE/EXPIRED`; clock trước `created` → `STALE/CREATED_IN_FUTURE` |
| Version | chỉ `checkpoint-v1` / `investigation-scope-v1` / `checkpoint-select-v1` | Lệch bất kỳ version → `STALE/VERSION_UNSUPPORTED`, nạp 0 |
| Scope | `scope_sha256` khớp tuyệt đối + từng thành phần | Sai service/environment/cutoff/snapshot/scope-hash → `STALE` reason riêng; incident khác cùng env/service → `ABSENT` |
| Provenance | hash trên bản render canonical; `expires = created + ttl` | Sửa field không rehash, hoặc rehash nhưng sai công thức expiry, hoặc field ngoài allowlist → `STALE/PROVENANCE_MISMATCH` / `INVALID_RECORD`, loại toàn record |
| Thứ tự chọn ref | `(-support_count, first_turn_index, evidence_key)` | Tổng thứ tự xác định; kết quả lặp lại byte-identical |

Bảng đo ngân sách (một request resume trên fixture T03, canonical JSON,
byte = độ dài UTF-8):

| Chế độ | Tổng UTF-8 | Token tham chiếu | Ref | Hyp |
| --- | --- | --- | --- | --- |
| resume-with-memory | 11729 | 4577 | 14 | 3 |
| no-memory | 320 | 100 | 0 | 0 |
| full-history (chỉ đếm local) | 12638 | 4883 | 18 | 4 |

Memory cộng thêm so với không-memory: +11409 byte / +4477 token tham
chiếu. Full-history chỉ lớn hơn memory +909 byte / +306 token (memory =
92,81% tổng full-history) vì cả hai cùng mang ref dạng metadata; phần bị
loại thật sự nằm ở **số mục và cổng**: tại writer loại
`ev-unit-013`/`ev-unit-014` (`REF_CAP_16`), khi đọc rớt `ev-changed`
(`SOURCE_CHANGED`) và `ev-missing-source` (`SOURCE_UNAVAILABLE`), giả
thuyết `CLOSED` bị loại, giả thuyết mất mọi hậu thuẫn mang sang gắn cờ
`orphaned`. Chỉ `FOUND_FRESH` nạp nội dung vào model; `ABSENT`/`STALE`/
`UNAVAILABLE` đều 0 byte tại biên model và không được gọi là evidence mới.

Số đo live trên checkpoint A đã fetch từ lab (S07-T06-live, cùng biên
đo và serializer/tokenizer tham chiếu đã pin; record tối thiểu 1 ref +
1 giả thuyết `OPEN`, span tham chiếu 128 byte):

| Chế độ (live) | Tổng UTF-8 | Token tham chiếu | Ref | Hyp |
| --- | --- | --- | --- | --- |
| resume-with-memory | 1336 | 474 | 1 | 1 |
| no-memory | 320 | 100 | 0 | 0 |

Memory cộng thêm so với không-memory: **+1016 byte / +374 token tham
chiếu** (background 305/98; memory block 1006/373; tổng gồm wrapper
keys). Payload canonical của toàn record live A: 1855 byte / 683 token
tham chiếu, trong cap 65536 byte. Bảng local ở trên là dân số fixture
khác (14 ref đã qua cổng so với 1 ref đã lưu): **không** suy tỉ lệ
memory/full-history của fixture sang record live, và full-history
không có bản live để đếm (analog local-only, `sent_to_model=false`) —
hiệu số +909/+306 chỉ có ý nghĩa trong dân số fixture.

Cap đã kiểm trên bản sao trong bộ nhớ của chính record live đã fetch
(S07-T06-live, qua reader cổng-đầy-đủ của harness; không ghi gì vào
lab): record thật 1 ref/1 hyp/1855 byte giữ `FOUND_FRESH`; 17 ref →
`STALE/INVALID_RECORD` nạp 0; 9 giả thuyết → `STALE/INVALID_RECORD`
nạp 0; đúng 65536 byte → `FOUND_FRESH`; 65537 byte →
`STALE/PAYLOAD_TOO_LARGE` nạp 0 (vượt cap 1 byte làm mất toàn bộ
record); xóa `hypotheses` hoặc `evidence_refs` →
`STALE/INVALID_RECORD` nạp 0. Đây là cùng các ngưỡng của bảng đầu
mục 5, nay có quan sát trực tiếp trên dữ liệu live bên cạnh kỳ vọng
local. Lưu ý: ở đợt T06-live, `delivery_registry_ref_count=0` ở mọi
probe (chưa tái kiểm envelope trên đường live đó); ref của record này
đã được tái kiểm qua seam ở đợt continuation (mục 1) với envelope
local dựng từ nguồn synthetic đã pin.

## 6. Kiểm bằng chứng, provenance và trạng thái đóng/chưa xác minh

Đọc kết quả của từng bước theo cùng một bộ kiểm:

- **Provenance theo ref:** bằng chứng trong checkpoint là tham chiếu
  hash/provenance (`evidence_key`, chunk hash, span, `document_key`),
  không phải thân văn bản. Khi resume, từng ref phải tái kiểm với hit
  tươi khớp trường ràng buộc nội dung (`_same_content`); citation đã
  lưu chỉ là provenance-only, citation mới phải qua `citation_id_for`
  với envelope tươi. Ref rớt không được nạp, không backfill ref writer
  đã loại, và không lặng lẽ coi giả thuyết `OPEN` mất hậu thuẫn là có
  hậu thuẫn.
- **Ba trạng thái lỗi khác nhau:** `ABSENT` (không có hàng cho đúng
  khóa) ≠ `STALE/*` (có hàng nhưng cũ/sai scope/hỏng provenance) ≠
  `UNAVAILABLE/STORE_UNREACHABLE` (không tới được store). Cả ba cùng nạp
  0 nhưng verdict khác nhau; suy một trạng thái thành trạng thái khác
  là lỗi đọc bằng chứng.
- **Store bất biến khi đọc:** mọi ca đọc của T03 giữ nguyên store sau
  khi đọc (`store_unchanged_after_all_reads=True`); thao tác khóa B của
  T05 không đổi hàng hiện hành của khóa A. Trên lab thật, các đợt
  T05-live/T06-live/T07-live/continuation chỉ `SELECT` (riêng
  `write-b` của T05-live ghi đúng 1 hàng khóa B và hàng A giữ nguyên
  tuyệt đối trước–sau). Đọc không bao giờ là ghi.
- **Bằng chứng đã lọc:** các file trong `artifacts/sprint-7/s07-t0*/`
  chỉ chứa alias/count/hash/reason/clock/pin đã công bố. Trước khi chia
  sẻ bất kỳ evidence nào, rà soát không có secret/token/DSN, không
  body corpus/runbook/transcript, không nhãn/ground truth/ca riêng,
  không định danh workspace không cần thiết, và không ảnh UI nào —
  guide này cố ý không dùng ảnh, càng không chụp màn hình login/MFA.
- **Verdict theo mốc và theo bề mặt:** `count=0` trước ngày
  2026-12-12 là lịch sử đóng tại G1, không phủ nhận lab đã mở sau đó;
  ngược lại, PASS live chỉ có giá trị trong ranh giới đã khai (đường
  profile CLI + `psycopg`, record còn trong TTL, số đo kèm điều kiện
  đo). Hết TTL, `STALE/EXPIRED` là verdict đúng của reader chứ không
  phải bằng chứng ngược lại của các đợt đã PASS trong TTL. Số đo CLI
  control-plane (resolve/mint token) không được báo là pha kết nối
  DB, và kết quả local không bao giờ thay verdict Lakebase — chỉ
  evidence live mới thay trạng thái `chưa xác minh` của đúng bề mặt đó.

## 7. Phần S04 baseline dùng để đối chiếu

Sprint 7 là lớp checkpoint bổ sung trên seam S04 (baseline `3afc2878`),
không đổi mặc định S04 và không chuyển ledger/trace trong tiến trình
thành bộ nhớ xuyên phiên. Ba vòng đời phân biệt rõ: context của một
lượt (`tool_loop.py`), memory trong phiên (`investigation_session.py`,
ledger trong tiến trình trên scope đóng băng) và trạng thái incident
xuyên phiên (checkpoint của sprint này). `delivery.py` chỉ cấp citation
khi runtime thực sự giao chứng cứ; `scope.py` nhận scope từ runtime,
không từ input/model; `trace_bridge.py` chỉ chiếu metadata đã lọc.

Harness T03/T05/T06 dùng nguyên các hàm seam thật đó
(`record_from_hit`, `InMemoryDeliveryRegistry`, `citation_id_for`,
`InvestigationScope`) trên store fixture trong tiến trình — vì vậy
chúng chứng minh hợp đồng đọc/ghi ở lớp logic. Nhánh live dùng cùng
hợp đồng đó ở biên store trên Lakebase thật (adapter tra cứu theo khóa
rồi áp cổng hợp đồng, qua profile CLI + `psycopg`), và đợt
continuation chạy seam thật trên bytes đã fetch với registry local
mới. Phần vẫn chưa được chứng minh ở cả hai nhánh: adapter/identity
trong notebook runtime đích, dispatcher retrieval live, và
RLS/quyền native theo namespace/schema ngoài phép ghi/đọc append-only
đã quan sát trên lab. Không sửa `src/`, không đổi baseline/ABI S04,
không sửa Gold/corpus/freeze S05 trong cả sprint.

## 8. Lệnh mở lại sau TTL và pha lạnh (lab đã có)

G1 đã mở bằng lượt tạo lab duy nhất có ủy quyền riêng; mục này không
còn hướng dẫn mở G1 lần đầu. Mở lại chạy từ **điều kiện đầu tiên còn
thiếu** (lab còn đó không, record còn tươi không, endpoint đã suspend
chưa) và giữ nguyên evidence cũ: lượt mới ghi vào thư mục/tên file
riêng của lượt đó, không ghi đè evidence đã review của các đợt trước.
`probe.py` của T01 hardcode đầu ra `probe-results.json` cạnh chính nó
và không nhận tham số output, nên mọi lần chạy lại preflight trọn bộ
vẫn dùng cơ chế copy-probe của mục 8.1 — **không** chạy trực tiếp file
đã đóng băng đó.

### 8.1 Kiểm lại lab đã có (điều kiện tiên quyết, read-only)

```powershell
# 1. Kiểm tối thiểu: lab duy nhất còn hiện diện với identity của
#    profile đã duyệt (không lưu raw output, chỉ ghi số đếm đã lọc):
Remove-Item Env:DATABRICKS_HOST -ErrorAction SilentlyContinue
Remove-Item Env:DATABRICKS_TOKEN -ErrorAction SilentlyContinue
Remove-Item Env:DATABRICKS_WAREHOUSE_ID -ErrorAction SilentlyContinue
databricks -p AI-Incident-Commander postgres list-projects -o json
#    Kỳ vọng: rc=0, count=1, đúng tên lab s07-memory-lab. count=0 hoặc
#    tên khác thì dừng; không tự tạo project thay thế.

# 2. Trọn bộ preflight mà không ghi đè evidence T01: copy probe sang
#    thư mục lượt mới (OUT của probe là thư mục chứa chính nó), chạy
#    bản copy, rồi đổi tên đầu ra trong thư mục lượt mới:
New-Item -ItemType Directory -Force artifacts/sprint-7/s07-t01/reopen-c2 | Out-Null
Copy-Item artifacts/sprint-7/s07-t01/probe.py artifacts/sprint-7/s07-t01/reopen-c2/probe.py
uv run python artifacts/sprint-7/s07-t01/reopen-c2/probe.py
Move-Item artifacts/sprint-7/s07-t01/reopen-c2/probe-results.json artifacts/sprint-7/s07-t01/reopen-c2/probe-results-c2.json
```

Bản gốc `artifacts/sprint-7/s07-t01/probe.py` và `probe-results.json`
của nó (bằng chứng lịch sử `count=0` trước khi tạo lab) giữ nguyên
không sửa; cơ chế copy-probe này đã được kiểm thực tế ở lượt c1 của
guide (bản copy trong thư mục tạm: đầu ra sinh trong thư mục mới,
file gốc không đổi hash). Metadata G2 hiện hành đọc lại bằng đúng
lệnh `live.py g2` ở mục 4.4; timeout hiệu lực của endpoint đọc trên
bề mặt status như S07-T07-live đã làm (quan sát đợt trước: `86400s`),
không suy từ công bố.

### 8.2 Tạo checkpoint tươi sau TTL rồi chạy lại trình tự live

Khi đã qua `2026-12-13T08:58:23Z`, checkpoint A v1 hết tươi theo thiết
kế: đọc lại bằng `live.py read` ở mục 4.4 phải cho kiểm freshness
thất bại (ở cổng harness/continuation, verdict đúng hợp đồng là
`STALE/EXPIRED`, nạp 0) — không phải lỗi auth/kết nối và không tự gia
hạn hàng cũ. Hàng hết hạn giữ nguyên trong lab làm lịch sử; không
`UPDATE`/`DELETE` dữ liệu checkpoint.

1. **Kiểm lab trước mọi phép ghi:** chạy mục 8.1; chỉ đi tiếp khi
   đúng 1 project `s07-memory-lab`. Ghi số đếm đã lọc vào file lượt
   mới (vd `probe-check-c2.json` trong thư mục lượt), không ghi đè
   `probe-check.json` cũ của T04-blocked hay các evidence đã review.
2. **Ủy quyền ghi lượt mới:** việc tạo checkpoint version mới là
   phép ghi mới vào lab, cần ủy quyền riêng của chủ dự án (như lượt
   tạo lab 2026-12-12) — không tự suy từ ủy quyền của đợt trước.
3. **Không chạy lại `live.py write` nguyên si:** pha `write` của
   T04-live ghi một lần version 1; chạy lại sẽ đụng khóa chính
   `(namespace_alias, incident_id, checkpoint_version)` đúng thiết kế
   append-only. Hiện không có lệnh `write` version-mới sẵn trong
   `artifacts/`: lượt mở lại tạo script ghi mới trong thư mục lượt
   riêng (vd `artifacts/sprint-7/s07-t04-live/reopen-c2/`) trên nền
   resolver của `live.py`, spec của T02 và seam S04, ghi checkpoint
   version `N+1` với `expected_current_version = N` khai tường minh,
   đúng schema đóng 22 trường và TTL đã chốt cho cửa sổ đo (đo pha
   lạnh: TTL phải bao phủ cả thời gian chờ idle, mục 8.3). Đầu ra
   nằm ở file lượt mới (vd `live-results-c2.json`); không sửa các
   file đã đóng băng của T02/T03/T04-live và không ghi đè evidence
   đã review.
4. **Đọc lại bằng tiến trình mới** đúng khóa/version mới (kiểm
   version/hash/scope/TTL, giả thuyết `OPEN` giữ nguyên), rồi chạy
   lại nguyên trình tự phiên sạch của mục 4.4 trên record tươi đó:
   `live.py g2`/`g3`/`read`, các pha chỉ-đọc của T05-live
   (`positive`/`verify`; `negative` là pha trước-ghi-B nên không
   chạy lại nguyên trạng sau khi B đã tồn tại), continuation, và
   T06-live. Lưu ý ranh giới: các script live hiện có pin version 1
   và hash của checkpoint A này trong kỳ vọng của chúng, nên trên
   record version mới chúng chỉ tái lập được sau khi lượt mở lại
   đối chiếu và điều chỉnh đúng các pin đó trong thư mục lượt riêng
   của mình (kỳ vọng mới đăng ký trước khi chạy, như quy ước của
   T05-live) — không sửa script/evidence đã review để ép khớp. Số đo
   kỳ vọng chỉ là **đối chiếu** với các số đã công bố ở mục 5 —
   record mới có `created`/`expires`/hash khác nên mọi con số phải
   đo lại, không dán số cũ thành quan sát mới. Độ trễ nền tảng tách
   riêng ở mục 8.3, không gộp vào chất lượng truy hồi.

### 8.3 Đo pha lạnh (điều kiện mở lại, theo S07-T07-live)

Pha ấm đã đo được (mục 1/4.4); pha lạnh vẫn `chưa xác minh`. Script đo
đã có (`measure_phases.py` của S07-T07-live, lệnh ở mục 4.4) — việc
còn thiếu là điều kiện, không phải script:

1. **Có checkpoint sống tới mốc lạnh.** Timeout hiệu lực đã quan
   sát là `86400s` tính từ hoạt động cuối, trong khi checkpoint A v1
   hết hạn `2026-12-13T08:58:23Z` — tức hết tươi trước mốc suspend
   đầu tiên có thể. Trước đợt lạnh cần checkpoint tươi (mục 8.2, ủy
   quyền riêng) có TTL bao phủ cả thời gian chờ idle lẫn cửa sổ đo;
   hoặc chấp nhận tường minh cặp `STALE/EXPIRED` == `STALE/EXPIRED`
   với khẳng định yếu hơn. Không dùng checkpoint hết hạn để tuyên
   verdict lạnh/ấm.
2. **Chờ idle tự nhiên, không đốt kết nối.** Ngừng mọi kết nối tới
   lab cho tới khi đủ timeout hiệu lực quan sát được tại thời điểm
   đó; không ép suspend, không đổi cấu hình, không lặp kết nối đốt
   quota.
3. **Quan sát trạng thái trước khi kết nối.** Đọc `get-endpoint`:
   chỉ tiến hành đo lạnh nếu `current_state` cho thấy trạng thái
   ngủ/idle (khác `ACTIVE`); ghi `current_state` +
   `last_active_time` kèm mốc thời gian. Vẫn `ACTIVE` thì chưa
   suspend — ghi nhận và chờ tiếp, không kết nối trước để "thử".
4. **Đo lạnh rồi ấm trên cùng định danh:** chạy `measure_phases.py`
   của mục 4.4 — lần lặp đầu sau ngủ là kết nối lạnh (connect gồm
   kích hoạt nếu có), các lần ngay sau là ấm; cùng checkpoint, cùng
   truy vấn, cùng reader policy như pha ấm đã đo. Kết quả lượt lạnh
   ghi vào thư mục lượt riêng, không ghi đè `results.json` đã nộp
   của đợt ấm khi chưa sao lưu/đối chiếu.
5. **Chỉ so latency khi verdict trùng.** Verdict + hash + version +
   số ref/giả thuyết phải giống hệt giữa lạnh và ấm; khác nhau là
   phân kỳ truy hồi cần điều tra riêng, không lấy trung bình và
   không báo "lạnh chậm hơn". Một cặp đo là quan sát theo điều kiện
   đã ghi (trạng thái trước kết nối, timeout hiệu lực, route/driver,
   số lần lặp, mốc thời gian), không phải SLA/benchmark; kế hoạch
   không đặt ngưỡng latency.

## 9. Giới hạn và phần chưa kiểm chứng

- Bề mặt native đã được xác minh **một phần, đúng ranh giới đã khai ở
  mục 1**: project/endpoint/database thật của lab, ghi/đọc checkpoint
  hai phiên và cách ly ở biên store qua profile CLI + `psycopg`;
  continuation qua seam với registry local trên bytes đã fetch. Chưa
  xác minh: adapter/identity/retrieval trong notebook runtime đích,
  dispatcher retrieval live, RLS/quyền native theo namespace/schema
  ngoài phép ghi/đọc append-only đã quan sát, và đường
  `databricks psql`. Harness local là đối chứng của hợp đồng, không
  thay các verdict live này — và ngược lại.
- Trạng thái `count=0` trong T01/T04-blocked/T07 cũ là quan sát
  lịch sử trước khi lab được tạo theo ủy quyền; nó không phân biệt
  được "chưa tạo" với "không có quyền xem" tại thời điểm đó, và guide
  không suy một trong hai như nguyên nhân, cũng không suy quota.
  Từ mốc tạo lab ngày 2026-12-12, verdict G1 hiện hành là mở cho
  đúng project `s07-memory-lab` (mục 3).
- Hiệu lực live có hạn theo TTL: checkpoint A v1 tới
  `2026-12-13T08:58:23Z`. Sau mốc đó các lệnh mục 4.4 phải báo cũ ở
  cổng freshness và các số live (1336 byte/474 token, pha ấm) không
  tái lập được cho tới khi có checkpoint tươi theo mục 8.2; số đo
  trên record mới phải đo lại vì `created`/`expires`/hash khác.
- Số đo ngân sách là khối metadata tại biên (hash + span), không
  phải thân văn bản được nạp; tỉ lệ local 92,81% và hiệu số
  full-history − memory chỉ có ý nghĩa trong dân số fixture, không
  suy ra cho transcript thật hay record live tối thiểu. Token là
  tokenizer tham chiếu local (`cl100k_base`), không phải usage của
  model đích; không model nào được gọi trong mọi đợt live này
  (`checkpoint_bytes_to_model=0`). Full-history không có bản live
  (analog local-only, không gửi đi đâu).
- Pha lạnh **chưa xác minh** toàn bộ: chưa có kết nối lạnh nào được
  quan sát, chưa có sự kiện suspend nào của endpoint lab. Các số
  ấm là n=3 trong một phiên trên một endpoint (connect lần đầu cao
  hơn nhưng endpoint đã `ACTIVE` — không quy cho kích hoạt lạnh;
  truy vấn biến thiên 244/233/1315 ms) — quan sát theo điều kiện đã
  ghi, không phải phân phối độ trễ hay SLA.
- Ổn định phiên: lượt mẫu local của guide (T02/T03/T05/T06) đã tái
  lập ở c1 và c2 với hash khớp pin; riêng T06 local phụ thuộc
  `tiktoken` trong môi trường `python` hệ thống (xem bẫy ở mục 4.3),
  còn T06-live cần đúng lệnh `uv run --python 3.13` ở mục 4.4.
- Phần chưa kiểm chứng này giữ mở sau guide: các PASS ở mục 1 đóng
  đúng bề mặt và ranh giới của chúng, không đóng milestone như đã
  kiểm chứng native end-to-end trong runtime đích, và không có
  cutover nào vào đường mặc định hay baseline S04.

## 10. Đối chiếu domain chứng chỉ

| Domain | Phần Sprint 7 đã thực hành (có bằng chứng) | Phần chưa tính |
| --- | --- | --- |
| GenAI Engineer Associate — *Memory Architecture with Lakebase & MLflow* | Phân biệt context lượt chạy / memory trong phiên / trạng thái xuyên phiên; hợp đồng checkpoint có scope/TTL/provenance; negative control cách ly và đo ngân sách nạp có chọn lọc ở nhánh local **và trên lab thật** (ghi/đọc hai phiên, budget live 1336 byte/474 token tham chiếu) | Adapter/identity trong notebook runtime đích; RLS/quyền native theo namespace/schema ngoài phép ghi/đọc append-only đã quan sát; pha lạnh |
| GenAI Engineer Associate — *Multi-Agent & Long-Horizon Task Design* | Dừng–tiếp tục từ checkpoint đã kiểm lại thay vì mang transcript/ledger/cache cũ — ở drill local hai tiến trình và trên record live (continuation: tái kiểm ref, citation tươi, chọn bước tiếp theo); mục bị loại không vào model, giả thuyết `OPEN` không bị nâng thành fact; tách pha ấm khỏi chất lượng truy hồi bằng số đo thật cùng verdict | Resume trong notebook runtime đích với dispatcher retrieval live và lượt model thật (các đợt live giữ 0 byte nạp vào model); chênh lệch lạnh/ấm |

## 11. Chỉ mục artifact T01–T08

Thư mục `artifacts/sprint-7/` bị gitignore theo quy ước sprint và chỉ
tồn tại trong checkout này; cột lệnh là cách tái lập evidence tương ứng
từ gốc repo. Chỉ mục của chính guide nằm tại
`artifacts/sprint-7/s07-t08/`.

| Task | Tài liệu chốt | Artifact (probe/script + evidence đã lọc) | Review |
| --- | --- | --- | --- |
| S07-T01 Preflight (A1, Light) | `s07-t01/matrix.md` | `s07-t01/probe.py`, `probe-results.json`, `summary.md` | — (Light, không gate) |
| S07-T02 Hợp đồng (A2, Light+review) | `s07-t02/spec.md` | `s07-t02/verify_example.py`, `example.json`, `summary.md` | c1r1 `changes_requested` → c1r2 PASS (`review-c1-r2.md`) |
| S07-T03 Harness local (A2, Light+review) | — | `s07-t03/harness.py`, `results.json`, `summary.md` | c1r1 PASS |
| S07-T04 Blocked-live lịch sử (Light) | — | `s07-t04/probe-check.json`, `summary.md` (trạng thái `count=0` trước khi tạo lab) | — (Light, không gate) |
| S07-T04 Drill local (Light+review) | `s07-t04/resume-drill-summary.md` | `s07-t04/resume_drill.py`, `resume-drill-results.json` | c1r1 PASS (`review-drill-c1-r1.md`) |
| S07-T05 Negative local (A4, Light+review) | — | `s07-t05/negative_control.py`, `results.json`, `summary.md` | c1r1 PASS |
| S07-T06 Budget local (A5, Light+review) | — | `s07-t06/measure_context_budget.py`, `results.json`, `summary.md` | c1r1 PASS |
| S07-T07 Pha kết nối cũ (A5 phần pha, Light) | — | `s07-t07/probe-check.json`, `summary.md` (chưa xác minh tại G1 đóng) | — (Light, không gate) |
| S07-T04-live (A3-live, Light+review) | `s07-t04-live/summary.md` | `s07-t04-live/live.py`, `g2-results.json`, `g3-results.json`, `g3-write-results.json`, `g3-readback-results.json` | c1r1 PASS (`review-c1-r1.md`) |
| S07-T04-live continuation | `s07-t04-live/continuation/summary.md` | `s07-t04-live/continuation/live_continuation.py`, `results.json` | c1r1 PASS 29/29 (`continuation/review-c1-r1.md`) |
| S07-T05-live (A4-live, Light+review) | `s07-t05-live/summary.md` | `s07-t05-live/negative_control.py`, `positive-results.json`, `negative-results.json`, `mutation-guard-results.json`, `verify-results.json` | c1r1 PASS (`review-c1-r1.md`) |
| S07-T06-live (A5-live, Light+review) | `s07-t06-live/summary.md` | `s07-t06-live/measure_live_context_budget.py`, `results.json` | c1r1 PASS (`review-c1-r1.md`) |
| S07-T07-live Pha ấm (A5 phần pha, Light) | `s07-t07-live/summary.md` | `s07-t07-live/measure_phases.py`, `results.json` | — (Light, không gate) |
| S07-T08 Guide này (A6, Light+review) | `docs/sprint-7-reproduction.md` | `s07-t08/index.md`, `rerun-results.md`, `summary.md` | c1r1 `changes_requested` → c1r2 PASS (lịch sử); c2 nộp lại round 1 |

Review report của từng vòng nằm cùng thư mục artifact của task
(`review-c1-r*.md`). Khi chạy lại các bước ở mục 4: các script local
ghi đè đúng file của bước đó theo quy ước của chúng (nội dung
deterministic nên hash phải khớp pin ở mục 4); các script live
(T04-live read, continuation, T06-live, T07-live) cũng ghi vào file
của chính đợt đó nhưng kèm mốc fetch/đo mới trong TTL — mọi số,
verdict và hash ngoài đồng hồ phải khớp pin ở mục 1/2/5. Riêng
preflight T01 đi qua cơ chế copy-probe (mục 8.1), và mọi đầu ra của
lượt mở lại sau TTL/pha lạnh đi qua thư mục/tên file riêng của lượt
(vd `reopen-c2/`, `probe-check-c2.json`, `live-results-c2.json`) để
giữ nguyên evidence lịch sử đóng cổng và evidence đã review của các
đợt live.
