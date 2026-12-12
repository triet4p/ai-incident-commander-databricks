# Hướng dẫn tái tạo Sprint 8 — Context compaction (full / trimming / compaction)

Tài liệu này cho phép một phiên sạch tái tạo Sprint 8 theo đúng quyền
thực có: đối chiếu pin/identity, nạp fixture synthetic đã đóng băng,
chạy cổng preflight → đặc tả phép chiếu → ca biên/oracle → harness ba
mode → đối chiếu giữ–mất/truy nguồn → đo lượng context, tất cả ở
nhánh **local** không cần quyền cloud; rồi ghi lệnh mở lại platform
từ G0/G1/G2 cho phần chưa được ủy quyền chạy notebook. Mọi tuyên bố
đối chiếu được với bằng chứng đã lọc của S08-T01..S08-T07; lượt chạy
mẫu của T08 (sáu lệnh local từ phiên sạch, đối chiếu hash trước/sau
để chứng minh không ghi đè evidence đã review) ghi riêng ở
`artifacts/sprint-8/s08-t08/rerun-results.md` — là quan sát tái lập
của lượt này, không thay các lượt đã review của T01–T07.

Ranh giới xuất bản của guide: không secret/token/DSN, không thân văn
bản mục của fixture hay body corpus/runbook/transcript, không bảng
kỳ vọng oracle, không nhãn/ground truth/ca riêng ngoài định danh ca
synthetic đã công bố ở các task trước, không định danh workspace/
endpoint không cần thiết (chỉ tên lab tự chọn `s07-memory-lab` từ
Sprint 7 và alias/hash synthetic đã công bố), và không ảnh login/MFA.
Các lệnh notebook ở mục 8.3 là **chưa thực thi**: không lệnh dispatch
nào được ghi ở đây như quan sát, và kỳ vọng cho chúng là đối chiếu
điều kiện mở lại, không phải kết quả đã chạy.

Nhãn trạng thái dùng xuyên suốt, giữ nguyên từ các task trước:

- `local`: phép kiểm thật đã chạy trên máy local/fixture này.
- `CLI-observed`: state/shape/readback quan sát qua CLI hoặc driver
  với profile đã duyệt; không chứng minh identity của notebook runtime.
- `platform`: hành vi trên Databricks compute bằng identity của
  runtime đích — nhãn duy nhất chứng minh đường chạy notebook.
- `chưa xác minh`: chưa có phép kiểm nào xác nhận được trên bề mặt đó.

## 1. Verdict riêng từng bề mặt (đọc trước khi chọn nhánh)

Các bề mặt không gộp chung một verdict. Trạng thái tại ngày chốt
2026-12-12 như sau:

| Bề mặt | Verdict | Bằng chứng chốt |
| --- | --- | --- |
| `local` — pin/cohort preflight (G0/G1) | **Đạt** | S08-T01: 9/9 file pin tồn tại kèm sha256, seam S04 còn nguyên 4/4 token, cohort 7/7 theo đồng hồ pin; S08-T07 kiểm tươi lại: HEAD khớp pin đóng, cohort 7/7 PASS |
| `local` — đặc tả phép chiếu (A2) | **Đạt** (PASS c1r1) | S08-T02: `spec.md` + `verify_projection.py` 24/24; ba mode phân biệt trên cùng timeline, ca âm nâng `OPEN`→fact bị bắt |
| `local` — fixture/ca biên + oracle độc lập (A3) | **Đạt** | S08-T03: 32/32, 11/11 đột biến âm bị bắt đúng mã; oracle chốt trước lượt kiểm, tách khỏi input |
| `local` — harness ba mode tại biên (A3) | **Đạt** (PASS c1r1) | S08-T04: 33/33; FULL@8192 nguyên trạng, TRIM@4600 mất 6 mục có sổ, COMPACT@4600 không mất mục bắt buộc; hai mode dừng-cap đúng pin |
| `local` — giữ–mất/truy nguồn (A4) | **Đạt** (PASS c1r1) | S08-T05: 41/41; COMPACT còn nội dung 17/19, 12/12 entry truy sạch, 9/9 probe phủ định bị bắt đúng mã |
| `local` — đo lượng context/rubric (A5) | **Đạt** (PASS c1r1) | S08-T06: 33/33; COMPACT nhỏ hơn FULL cả byte lẫn token tham chiếu nhưng **không** nhỏ hơn TRIM về byte (+220, token −10: hai thước ngược dấu, báo cả hai) |
| `CLI-observed` — identity/lab (G0/G1) | **Đạt cho đường CLI** | S08-T01: profile đã duyệt hợp lệ, `list-projects` rc=0 count=1, `get-project` xác nhận lab; S08-T07 kiểm tươi lại đạt |
| `CLI-observed` — hàng checkpoint trên cloud (G1) | **Đạt** | S08-T07: driver `g2`/`g3` đạt, tiến trình mới `read` cho `ok=true` 9/9 trên checkpoint A v1 thật — hash/scope khớp pin, `fresh_at_read=true` tại `2026-12-12T11:04:25Z` (còn `78838s`), giả thuyết `OPEN` giữ nguyên. Đây là readback qua CLI/driver, không phải đọc từ notebook |
| `platform` — notebook/compute (G0-platform/G2) | **chưa xác minh — điểm dừng** | S08-T07 (PASS c1r2 nhánh chặn): không notebook/compute nào chạy; năm mảnh mở lại ở mục 8.3 |

Hệ quả: phần đã thực hành thật gồm preflight local + CLI-observed
(kể cả readback hàng checkpoint qua driver), đặc tả, fixture/oracle,
harness/truy nguồn/đo lượng local đủ ba mode, và bản ghi blocker
T07 theo đúng cổng đầu tiên chưa đạt (G0-platform/G2). Phần vẫn
chưa xác minh: identity/quyền đọc/đường dispatch của notebook
runtime đích, model route/quota/egress từ notebook, phép đo input
thật tại runtime (gồm tool schemas thật), và mọi verdict chất lượng
model live. Không số local nào của T03–T06 được trình bày như quan
sát compute, và không payload local nào được nạp làm bằng chứng
platform.

## 2. Danh tính đóng băng đối chiếu trước mọi bước

Chốt pin trước khi nhìn kết quả; lệnh lệch pin thì dừng, không chạy
tiếp để "xem sao" (mục 4, tín hiệu dừng).

| Hạng mục | Pin |
| --- | --- |
| HEAD repo | `7ee52fe6d39428be994618a3480b43c22ce3b12f790b349fccd0053ed248d922` (branch `main`) — khớp mốc đóng Sprint 7 |
| Baseline S04 | `3afc2878` (commit + ancestor của HEAD) |
| Đóng S07 | `7ee52fe` (commit + ancestor của HEAD) |
| Seam S04 | `InvestigationSession.follow_up`, `DeliveryLedger`, `ToolLoop` + `paired_results` còn nguyên token trong `src/incident_investigation/` |
| Fixture T03 | 9 cụm lượt, 19 mục (`e00`..`e70`), 12 mục bắt buộc, `recent_keep_clusters=2`, policy `history-projection-v1` |
| Cap chốt trước khi kiểm | large=8192 / main=4600 / tiny=256 byte canonical — pin demo cố ý nhỏ để lộ cả nhánh vừa-cap và dừng-cap, không phải khuyến nghị vận hành |
| Payload kỳ vọng (local) | FULL@8192 `OK` 5619 byte; TRIM@4600 `OK_WITH_LOSS` 4218 byte (loss 6); COMPACT@4600 `OK_WITH_LOSS` 4438 byte (loss 3 dòng sổ: 2 NOTE loại + 1 gộp trùng); FULL@4600 và COMPACT@256 `STOP_CAP_EXCEEDED`, `gaps` đủ 12 mục bắt buộc |
| `results.json` T05 / T06 | sha256 `af4b63d6…59c9` / `64c5c274…57cdcd` (khớp lại ở lượt mẫu T08: hash trước/sau không đổi) |
| Lab | đúng 1 project `s07-memory-lab` (tạo ở Sprint 7 theo ủy quyền riêng); kiểm bằng `count` + `get-project` — trường `name` của `list-projects` là resource name, không phải display name |
| Checkpoint A v1 (S07) | khóa `lab-checkpoint`/`incident-synthetic-a` v1; hash `chk1_4d88a19b…920d`; TTL tới `2026-12-13T08:58:23Z` — mốc này là TTL của **record**, không phải hạn của lab hay quyền truy cập |
| Checkpoint B v1 (S07) | khác cohort A; hết hạn sau A `487s` |

### Inventory sha256 để phiên sạch kiểm bản copy đã lấy

`artifacts/*` bị gitignore nên cây harness/fixture phải lấy từ máy
đã đóng băng (mục 3). Bảng dưới đây là inventory công bố để phiên
sạch phân biệt bản copy đúng pin với bản drift bằng `sha256sum`
mà không cần artifacts cũ; `manifest.json` của T03 (hash trong
bảng) là authority gốc — map `files` của nó pin fixture/oracle/
checker/projector, khớp với inventory này tại lượt chốt.

| File (trong cây `artifacts/sprint-8/`) | sha256 |
| --- | --- |
| `s08-t03/fixture.json` | `8c95239cab69c6dbd289d6707342b95fcaf8673a8c855019835d9a486bf13875` |
| `s08-t03/oracle.json` | `93b4a6aa74169884f572262a9fc828ca850b20d9932d7812c180ef2410d6cef6` |
| `s08-t03/check_oracle.py` | `623593f7316a37187b927127b93c5adbc56a366ac86172ff8115bd4761159275` |
| `s08-t03/manifest.json` | `8928cc670dad2f1c40c89fb8c991f1e8340e3e14e02ecb1a851a13a5e480da8b` |
| `s08-t02/verify_projection.py` | `6ab113161380e109227af470cf9ab293cdcb924a0214753c66fc0f7f233d7a4e` |
| `s08-t02/spec.md` | `9a4608c1ba910bd514b398130199276c6c11e6996c11a4a2ab942846912e304b` |
| `s08-t02/example.json` | `aefd46a5e60d176fd9948a596b15416fe0d5b4ed418c6fab4ec2f902445eb328` |
| `s08-t04/harness.py` | `8b48944c9fff9a5b66169d422e88949b1a04544abdf42de489632656cb2d6793` |
| `s08-t05/trace.py` | `947527e01cac43a8da5d5c130dfa9f1fe3d940b93ed90227e38e40961dfbb75a` |
| `s08-t06/measure.py` | `dc7748b2e6ca6673926e12385016acfd4c916e34d657ff410d6406df3860ed7c` |
| `s08-t01/probe.py` | `dea2f7107702b9d7b904acc7d80adbb33ba433d7754faabef33adcbb05fcce58` |
| `s08-t07/live.py` | `fd45adab516783eaf0fe2ff1ad069e7735c74eb7105a8280fc13721353cfdaed` |
| `s08-t02/results.json` | `647714925274f4b28018a917b9aaef19f36d81642da2c30778f5de1c29585db4` |
| `s08-t03/results.json` | `53979f33499f29679640c924e2e5fc4a23205de751dfa7d361e29faa9e6d057f` |
| `s08-t04/results.json` | `fcb6198141e10ac09a5484464ee51904f4a332b28ca9237467ae97411c6a24d1` |
| `s08-t05/results.json` | `af4b63d6c5f47d82634de061f3a249b0e09a5da35bb1819900c4ee0ac96559c9` |
| `s08-t06/results.json` | `64c5c274413f5b564d23ead78b69c1b16cc16c5f1160e0f5abef71163a57cdcd` |

Cách kiểm trên máy mới, sau khi lấy cây `artifacts/sprint-8/`:

```bash
sha256sum artifacts/sprint-8/s08-t03/fixture.json artifacts/sprint-8/s08-t03/manifest.json artifacts/sprint-8/s08-t02/verify_projection.py artifacts/sprint-8/s08-t04/harness.py artifacts/sprint-8/s08-t05/trace.py artifacts/sprint-8/s08-t06/measure.py
```

Lệch bất kỳ hash nào trong bảng thì dừng: bản copy không đúng pin,
không chạy tiếp và không tự sửa pin cho khớp.

Mốc TTL nửa mở `[created, expires)`: tại đúng `expires` checkpoint
là `STALE/EXPIRED`, nạp 0 — hành vi đúng hợp đồng, không phải lỗi
auth. Qua mốc đó chỉ mở lại bằng checkpoint tươi theo guide
Sprint 7 §8.2 với ủy quyền ghi riêng (mục 8.2).

## 3. Điều kiện đầu vào và quyền thực có

- **Nhánh local không cần quyền cloud.** Chỉ cần repo ở đúng pin
  mục 2 và thư mục evidence local `artifacts/sprint-8/`. Lưu ý
  `artifacts/*` bị gitignore: một clone sạch chỉ có `docs/` + `src/`,
  **không** có harness/fixture. Muốn tái lập trên máy mới, cần lấy
  nguyên cây `artifacts/sprint-8/s08-t01/` … `s08-t06/` từ máy đã
  đóng băng chúng (các script này đọc chéo nhau qua thư mục anh em
  `s08-t02/…s08-t05/` nên phải giữ đúng cấu trúc cây, không copy lẻ
  một script), rồi đối chiếu sha256 ở mục 2/11 trước khi chạy.
- **Shell và trình thông dụng:** mọi block lệnh trong guide này là
  **bash** (trên Windows dùng Git Bash hoặc WSL; người đọc
  PowerShell tự chuyển `mkdir -p`/`cp`/`env -u` sang tương đương,
  không trộn hai shell trong một lượt). `uv run python …` cho
  T01–T05 (đúng lệnh đã chạy ở các task). T06 đo token tham chiếu
  bằng `tiktoken==0.9.0` (`cl100k_base`) và cần interpreter có sẵn
  package này để khớp đủ 33/33 như lượt chốt; lệnh đã kiểm ở lượt
  mẫu là `python3 …` trên máy có package. Máy sạch không có
  `python3`/`tiktoken` thì dùng fallback
  `uv run --no-project --python 3.13 --with "tiktoken==0.9.0" python artifacts/sprint-8/s08-t06/measure.py`
  (đã kiểm lại ở lượt sửa c1r2 của T08: `checks 33/33 passed`;
  bản không `--python 3.13` (Python 3.14) dựng không được
  `tiktoken==0.9.0`); thiếu package hoàn toàn
  thì token là `null` (không báo 0) chứ không đổi byte. Token tham
  chiếu không phải usage của model đích nào.
- **Lệnh ghi vào thư mục nào:** dạng thường (không cờ) của
  T02–T06 chỉ in kiểm và không ghi file. Dạng `--write-results`
  (và `--write-manifest` của T03) ghi đè `results.json`/`manifest.json`
  cạnh chính script — chỉ dùng trong thư mục lượt riêng của người
  chạy, **không** dùng lên thư mục T01–T07 đã review. Probe T01
  luôn ghi `probe-results.json` cạnh chính nó, nên lượt tái lập
  phải chạy từ bản copy trong thư mục lượt mới (cơ chế copy-probe
  của guide Sprint 7 §8.1, mục 4 Bước 0).
- **Nhánh CLI-observed** (mục 8.1) chạy với profile đã duyệt,
  biến host/token từ môi trường bị loại khỏi tiến trình con.
  Nhánh **platform** chưa có ủy quyền và chưa có lệnh dispatch đã
  chốt — xem mục 8.3, không tự suy từ quyền CLI.

## 4. Chạy lại mẫu nhỏ theo trình tự phiên sạch (nhánh local)

Chạy từ gốc repo ở đúng pin mục 2. Đây là trình tự đã thực thi
thật ở lượt mẫu T08 (chi tiết ở `artifacts/sprint-8/s08-t08/
rerun-results.md`); kỳ vọng từng bước nằm ở mục 5–6.

### Bước 0 — Preflight local bằng bản copy probe (không cần cloud)

```bash
mkdir -p artifacts/sprint-8/s08-t08
cp artifacts/sprint-8/s08-t01/probe.py artifacts/sprint-8/s08-t08/probe.py
uv run python artifacts/sprint-8/s08-t08/probe.py
```

- Kỳ vọng: rc=0, in `cohort=7/7 cli_attempted=False`; bản copy và
  bản gốc cùng sha256 (`dea2f710…cce58` ở lượt mẫu); đầu ra ghi
  `artifacts/sprint-8/s08-t08/probe-results.json`, file gốc của T01
  không bị đụng. Bỏ qua bước copy mà chạy thẳng probe gốc sẽ ghi
  đè evidence T01 — dừng và làm lại đúng mẫu trên.

### Bước 1 — Đặc tả phép chiếu (S08-T02)

```bash
uv run python artifacts/sprint-8/s08-t02/verify_projection.py
```

- Kỳ vọng: `CHECKS 24/24 PASS` — FULL@8192 = 4457 byte, TRIM@3600 =
  3370 byte, COMPACT@3600 = 3287 byte trên timeline ví dụ riêng của
  T02 (dân số khác fixture T03, không so chéo số); `OPEN` không bị
  nâng thành fact (`COMPACT-03`, âm `NEG-01` bị bắt).

### Bước 2 — Ca biên + oracle độc lập (S08-T03)

```bash
uv run python artifacts/sprint-8/s08-t03/check_oracle.py
```

- Kỳ vọng: `checks 32/32` — gồm 11 đột biến âm bị bắt đủ 11/11 đúng
  mã đã pin; oracle vắng trong fixture lẫn ba payload. Không chạy
  `--write-manifest`/`--write-results` lên thư mục này khi tái lập
  (sẽ ghi đè manifest/results đã pin); muốn xem file tự sinh thì
  chạy trên bản copy của cả cây `sprint-8/` trong thư mục lượt riêng.

### Bước 3 — Harness ba mode tại biên context (S08-T04)

```bash
uv run python artifacts/sprint-8/s08-t04/harness.py
```

- Kỳ vọng: `checks 33/33` — năm envelope FULL@8192 / FULL@4600 /
  TRIM@4600 / COMPACT@4600 / COMPACT@256 đúng outcome mục 5; lặp 3
  lần và đảo thứ tự đầu vào cho boundary hash giống hệt; đoạn bị bỏ
  không lọt lại qua kênh phụ (`BND-03/04`).

### Bước 4 — Giữ–mất và truy lại nguồn (S08-T05)

```bash
uv run python artifacts/sprint-8/s08-t05/trace.py
```

- Kỳ vọng: `checks 41/41` — 12/12 entry COMPACT truy sạch về mục
  nguồn; 9/9 probe phủ định bị bắt đúng mã (mục 6); mọi entry
  `citation_granted=false`, `is_source=false`.

### Bước 5 — Đo lượng context và rubric (S08-T06)

```bash
python3 artifacts/sprint-8/s08-t06/measure.py
# Fallback khi máy không có python3/tiktoken (xem mục 3):
uv run --no-project --python 3.13 --with "tiktoken==0.9.0" python artifacts/sprint-8/s08-t06/measure.py
```

- Kỳ vọng: `checks 33/33 passed`; `compact_vs_full_varying_bytes=-1181`,
  `trim_vs_full_varying_bytes=-1401`, `compact_vs_trim_varying_bytes=220`
  (dấu ngược giữa byte và token tham chiếu ở cặp COMPACT/TRIM là
  kết quả đã pin, không phải lỗi — mục 6). Usage thật là `null` ở
  mọi mode vì không gọi model; mode dừng-cap cũng `null`, không
  phải "nhỏ nhất".

- Tín hiệu dừng chung của nhánh local: rc khác 0, số kiểm lệch pin
  mục 5, hash manifest lệch, hoặc HEAD không khớp pin mục 2 — dừng
  ở bước đó, ghi trạng thái riêng, không đổi fixture/oracle/cap để
  ép khớp, không chạy `--write-*` lên thư mục đã review.

## 5. Bảng ngưỡng và kỳ vọng đối chiếu (local)

Ngưỡng là cap kỹ thuật chốt trước khi chạy để kiểm phép chiếu thực
sự tôn trọng giới hạn; không phải SLA hay ngưỡng "compaction phải
thắng bao nhiêu" — đó là mục tiêu nghiên cứu của kế hoạch, không
phải gate. Cap đo trên **payload canonical** tới biên model.

| Mode | Outcome kỳ vọng | Payload byte | Boundary byte | Mất / gaps |
| --- | --- | --- | --- | --- |
| FULL@8192 | `OK` | 5619 | 5805 | loss 0, gaps 0 |
| FULL@4600 | `STOP_CAP_EXCEEDED` | 0 phát hành (would-be 5619) | 205 | gaps đủ 12 mục bắt buộc |
| TRIM@4600 | `OK_WITH_LOSS` | 4218 | 4414 | loss 6 mục có sổ (e00, e01, e02, e10, e11, e12) |
| COMPACT@4600 | `OK_WITH_LOSS` | 4438 | 4637 | loss 3 dòng sổ (e00, e10 `COMPACT_NOTE_OMITTED`; e31 `COMPACT_MERGED_DUPLICATE`) — không mất mục bắt buộc |
| COMPACT@256 | `STOP_CAP_EXCEEDED` | 0 phát hành (would-be 4438) | 207 | gaps đủ 12 mục bắt buộc |

Quy tắc cổng đi kèm: FULL vượt cap thì dừng chứ không giả full
(không âm thầm trim rồi gọi là full); TRIM chỉ bỏ cụm lượt cũ nhất
nguyên vẹn (không cắt giữa cặp tool call/result) và báo mất từng
mục; COMPACT giữ 2 cụm gần nguyên trạng, phần cũ thành entry có
`derived_from`/`source_refs` với `is_source: false`. Mục bắt buộc
(fact đã xác nhận có nguồn CURRENT phù hợp, quyết định, ràng buộc,
giả thuyết, xung đột chưa phân giải) không bao giờ mất im lặng:
hoặc mang đúng trạng thái/phạm vi, hoặc toàn lượt dừng kèm `gaps`.
Giả thuyết `OPEN` giữ `OPEN`; quyết định/ràng buộc giữ nguyên
scope; xung đột giữ `UNRESOLVED` hai phía; fact trên ref `STALE`
xuống `CLAIM/UNVERIFIED` ở COMPACT (ở FULL/TRIM giữ nguyên verbatim
nhưng phải hạ cấp trước khi trích dẫn).

## 6. Đo lượng, rubric và truy nguồn đối chiếu

Số đo tại cùng một biên envelope (T06; byte = UTF-8 của envelope
canonical, phần biến thiên = `messages` là phần cap áp lên; biên
local không có tool schema — trường `tool_schemas` là false/null,
không đo thành 0):

| Mode | Tổng byte/token | Biến thiên byte/token | Rubric từ payload |
| --- | --- | --- | --- |
| FULL@8192 | 5805 / 1678 | 5619 / 1632 | `SUPPORTED_FROM_PAYLOAD` |
| TRIM@4600 | 4414 / 1270 | 4218 / 1220 | `PARTIAL_WITH_MANDATORY_GAP` (e01, e02 mất thật; e11 trùng phủ bởi e31) |
| COMPACT@4600 | 4637 / 1260 | 4438 / 1210 | `SUPPORTED_FROM_PAYLOAD` |
| FULL@4600 / COMPACT@256 | null (would-be kèm theo) | null | `NOT_DELIVERED` |

Delta phần biến thiên: TRIM so FULL −1401 byte / −412 token;
COMPACT so FULL −1181 / −422; **COMPACT so TRIM +220 byte nhưng −10
token tham chiếu** — compaction không thắng TRIM về byte ở cùng cap
4600, và thắng ở rubric (không gap bắt buộc, giả thuyết mở và fact
sớm còn dùng được, stale tự hạ cấp). Báo cả hai thước, không chọn
thước có lợi hơn; rubric chỉ chấm payload kiểm soát có hỗ trợ được
câu hỏi follow-up đã pin, không chấm chất lượng model.

Truy nguồn (T05): COMPACT còn nội dung 17/19 mục (12 entry nén + 2
verbatim gần; e31 gộp trùng dùng chung entry với e11 có dòng sổ);
TRIM còn 13/19; FULL 19/19. Bốn lớp tách bạch: *còn nội dung* /
*chỉ còn dòng sổ mất* (mất có sổ, không phải giữ) / *truy xác minh
được* (`VERIFIED_SUITABLE_CURRENT`, `VERIFIED_OPEN_NOT_FACT`,
`VERIFIED_VERBATIM`, `VERIFIED_DOWNGRADED_NONCITABLE`) / *mất hoặc
không xác thực* (`LOST_REPORTED_NO_CONTENT`). Ref trong entry nén
không phải citation đã cấp: chỉ ref được đọc lại, xác minh và cấp
lại qua cổng S04 của phiên hiện tại mới trích dẫn được. Chín probe
phủ định bị bắt đúng mã: sai khóa ref và đổi validity
(`SOURCE_REFS_CHANGED`), sai scope (`SCOPE_CHANGED`), `derived_from`
treo (`DANGLING_DERIVED_FROM`), sửa text (`TEXT_CHANGED`), entry tự
nhận là nguồn (`ENTRY_CLAIMS_SOURCE`), nâng giả thuyết thành fact
(`PROMOTED_TO_FACT`), trim mất e01 chỉ còn dòng sổ
(`LOST_REPORTED_NO_CONTENT`), ref stale thật
(`VERIFIED_DOWNGRADED_NONCITABLE`).

## 7. Kiểm bằng chứng, provenance và trạng thái đóng/chưa xác minh

- Mọi `results.json` của T02–T06 chỉ chứa id/loại/trạng thái/mã
  lý do/count/hash — không thân văn bản mục, không thân payload,
  không kỳ vọng oracle (các script tự kiểm `LEAK-*` trước khi ghi).
  Oracle nằm ở phía chấm sau replay; `replay()` của harness không
  thấy oracle.
- Provenance của lượt chạy được khóa bằng manifest T03 (hash
  fixture/oracle/checker/projector) và đối chiếu chéo giữa các
  task (T05 khớp hash/outcome với T04; T06 khớp byte với T04 và
  fate với T05, 0 lệch). Lượt mẫu T08 đối chiếu sha256 của bảy
  file gốc trước/sau: không đổi (xem `rerun-results.md`).
- Trạng thái đóng: A2–A5 đạt nhánh local (review c1r1 từng task);
  A1 đạt-nhánh-chặn với `CLI-observed` đạt kể cả hàng checkpoint
  (T07 PASS c1r2); A6 là guide này chờ review. `platform` chưa
  xác minh ở mọi mục — không có quan sát notebook nào.
- `local` chỉ chứng minh logic/hợp đồng trên fixture synthetic;
  `CLI-observed` chỉ chứng minh cloud state/shape/readback. Cả hai
  không suy ra được identity, dispatch hay chất lượng model của
  notebook runtime đích.

## 8. Lệnh mở lại platform từ G0/G1/G2

### 8.1 Kiểm lại G0/G1 read-only (đã thực thi ở T07; tái lập từ bản copy)

Trước mọi thao tác live, kiểm lại lab và hàng checkpoint bằng
đúng đường đã chạy ở S08-T07, luôn từ thư mục lượt mới (cơ chế
copy-probe; đầu ra không ghi đè evidence T01/T07):

```bash
mkdir -p artifacts/sprint-8/<luot-moi>
cp artifacts/sprint-8/s08-t01/probe.py artifacts/sprint-8/<luot-moi>/probe.py
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run python artifacts/sprint-8/<luot-moi>/probe.py --cli
cp artifacts/sprint-7/s07-t04-live/live.py artifacts/sprint-8/<luot-moi>/live.py
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run --with "psycopg[binary]" python artifacts/sprint-8/<luot-moi>/live.py g2
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run --with "psycopg[binary]" python artifacts/sprint-8/<luot-moi>/live.py g3
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run --with "psycopg[binary]" python artifacts/sprint-8/<luot-moi>/live.py read
```

- Kỳ vọng đối chiếu với T07: probe `count=1` + `get-project` xác
  nhận lab (shape `name` của list không chứa display name; kiểm
  lab bằng `count` + `get-project`, `count != 1` thì dừng, không
  tự tạo project thay thế); `g2` `gate_g2_open=true`; `g3` `SELECT 1`
  đạt; `read` trong TTL cho `ok=true` 9/9.
- Sau mốc `2026-12-13T08:58:23Z`: pha `read` phải cho
  `fresh_at_read=false` (`STALE/EXPIRED`, nạp 0) — hành vi đúng hợp
  đồng. Không tự gia hạn; mở lại theo mục 8.2.

### 8.2 Tạo checkpoint tươi sau TTL (cần ủy quyền ghi riêng)

Việc ghi version mới cần ủy quyền riêng của chủ dự án, theo guide
Sprint 7 §8.2: script ghi mới trong thư mục lượt riêng trên nền
resolver của `live.py` S07-T04-live, ghi checkpoint version mới
với `expected_current_version` tường minh, không UPDATE hàng cũ;
rồi đọc lại bằng tiến trình mới. Các script đã đóng băng pin
version 1 và hash checkpoint A nên chỉ tái lập trên record mới
sau khi lượt mở lại đối chiếu và điều chỉnh pin trong thư mục của
mình (kỳ vọng đăng ký trước khi chạy) — không sửa script/evidence
đã review để ép khớp. Record tươi bao cả cửa sổ cohort mới đo lại
mọi số; không dán số cũ thành quan sát mới.

### 8.3 G2 — Replay ba mode trên notebook compute (**chưa thực thi**)

Chưa có lệnh/cell dispatch notebook nào được kiểm chứng; mục này
ghi điều kiện mở lại, không phải lệnh đã chạy. Năm mảnh còn thiếu
(theo S08-T07), mở theo đúng thứ tự cổng:

1. **Ủy quyền riêng** cho thao tác live trên notebook (sync thư
   mục nào, dispatch bằng đường nào, trần quota/chi phí) — không
   suy từ ủy quyền các đợt trước hay từ quyền CLI.
2. **Đường chạy notebook đã duyệt**: đồng bộ đúng pin mục 2, kiểm
   nhỏ dispatch từ notebook trước khi chạy ba mode; không tự tạo
   job/cluster theo mặc định. Lệnh/cell cụ thể được chốt và ghi
   lại trong lượt được ủy quyền đầu tiên, kèm gắn mã lượt.
3. **Identity + quyền đọc từ notebook runtime**: notebook tự báo
   lớp identity/scope đã lọc, tự xác minh quyền đọc
   nguồn/checkpoint, key/version/hash/scope/cutoff và freshness
   từ chính runtime (G1-platform) — profile CLI không thay thế.
4. **Model route/quota/egress/trần từ notebook**: kiểm nhỏ route
   model từ notebook; không đổi workspace/route, không xin grant
   ngầm, không gửi dữ liệu ngoài quyền.
5. **Cửa sổ checkpoint tươi**: cohort phải hoàn tất trong TTL của
   record dùng cho lượt đó (mục 8.1/8.2); các nhánh nhận cùng một
   version/hash checkpoint đã qua cổng.

Khi cổng mở: notebook tự thu nguồn/tool results và dựng ba input
tại runtime từ cùng pin/cùng checkpoint (không nạp payload hay
boundary đã serialize từ máy dev, không nạp bảng oracle hay ref đã
mint local), nối run/turn/call/evidence/citation qua gate S04,
chấm giữ–mất/truy nguồn và rubric T06 trên chính lượt chạy đó.
Verdict platform chỉ đóng khi có evidence của chính lượt compute;
thiếu quyền/quota/compute/route ở mảnh nào thì dừng tại mảnh đó,
ghi `chưa xác minh` cho phần còn thiếu — sai scope/provenance là
lỗi phải sửa đúng runtime, không phải blocker. Lượt mở lại luôn
ghi thư mục mới, giữ nguyên evidence đã review.

## 9. Giới hạn và phần chưa kiểm chứng

- Định nghĩa fixture và thuật toán chiếu là synthetic tại biên
  local: không có tool schema/system prompt runtime thật trong
  phép đo (phần cố định ở T06 nhỏ hơn input platform thật), token
  chỉ là thước tham chiếu `cl100k_base` ngoại tuyến, usage thật
  là `null`.
- "Đọc lại nguồn" ở T05 là đọc ngược về mục nguồn đã pin trong
  fixture (khớp text/bộ ba ref/scope), không phải guard
  Gold/Databricks trên compute; probe cổng S04 dùng envelope stub.
- Chưa kiểm chứng trên platform: identity/quyền đọc/dispatch của
  notebook runtime, model route/quota, độ trễ/chi phí thật, hành
  vi khi compaction làm kết quả điều tra kém đi với model thật.
- Cap 8192/4600/256 là pin demo cho fixture nhỏ; không suy tỉ lệ
  tiết kiệm sang timeline dài hay record live. Hướng nghiên cứu
  (compaction có thắng trimming khi evidence cũ có ích không) vẫn
  mở — kết quả local hiện tại: COMPACT thua TRIM về byte, thắng về
  rubric/gap.
- Sprint 8 là đường demo opt-in: không thay mặc định, ABI, cổng
  quyền/citation S04 hay schema/store/read policy S07; không có
  thay đổi hành vi người dùng: README chỉ thêm một dòng chỉ mục
  tới guide này (như tiền lệ các guide Sprint 5/6/7); CHANGELOG
  không đổi.

## 10. Đối chiếu domain chứng chỉ

Ôn thi liên quan (đối chiếu khái niệm khi trình bày, không phải
evidence): *Foundations of Context Engineering* (chọn lọc context
tại biên model, tách phần cố định/biến thiên), *Context Compression
& Compaction* (giữ trạng thái xác minh và đường về nguồn khi nén,
phân biệt mất có sổ với mất im lặng), *Memory Architecture with
Lakebase & MLflow* (checkpoint chỉ là trạng thái đủ điều kiện để
resume, không phải transcript hay citation xuyên phiên).

## 11. Chỉ mục artifact T01–T08

Thư mục `artifacts/sprint-8/` là local, gitignored; guide này là
bản tổng hợp tracked duy nhất. Inventory sha256 đầy đủ của các
file harness/fixture/results nằm ở mục 2 (bảng inventory); riêng
`manifest.json` của T03 có sha256
`8928cc67…a480da8b` và là authority gốc cho hash
fixture/oracle/checker/projector.

| Task | Bằng chứng đã lọc | Verdict nhánh |
| --- | --- | --- |
| S08-T01 | `s08-t01/probe.py`, `probe-results.json`, `matrix.md`, `summary.md` | local Đạt; CLI-observed một phần (hàng checkpoint chưa đọc ở lượt đó); platform chưa xác minh |
| S08-T02 | `s08-t02/spec.md`, `example.json`, `verify_projection.py`, `results.json`, `summary.md` (`review-c1-r1.md` PASS) | local Đạt A2 |
| S08-T03 | `s08-t03/fixture.json`, `oracle.json`, `cases.md`, `check_oracle.py`, `manifest.json`, `results.json`, `summary.md` | local Đạt (Light) |
| S08-T04 | `s08-t04/harness.py`, `results.json`, `summary.md` (`review-c1-r1.md` PASS) | local Đạt A3 |
| S08-T05 | `s08-t05/trace.py`, `results.json`, `matrix.md`, `summary.md` (`review-c1-r1.md` PASS) | local Đạt A4 |
| S08-T06 | `s08-t06/measure.py`, `results.json`, `summary.md` (`review-c1-r1.md` PASS) | local Đạt A5 |
| S08-T07 | `s08-t07/probe.py`, `live.py`, `probe-results.json`, `g2-results.json`, `g3-results.json`, `g3-readback-results.json`, `matrix.md`, `summary.md` (`review-c1-r1.md`, `review-c1-r2.md` PASS nhánh chặn) | CLI-observed Đạt; platform chưa xác minh, dừng G0-platform/G2 |
| S08-T08 | `docs/sprint-8-reproduction.md` (guide này) + `s08-t08/index.md`, `rerun-results.md`, `probe.py` (bản copy), `probe-results.json`, `rerun-raw.log`, `hashes-before.txt`, `summary.md` | local: lượt mẫu đã chạy thật (mục 4); platform: chưa xác minh |
