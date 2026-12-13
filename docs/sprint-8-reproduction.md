# Hướng dẫn tái tạo Sprint 8 — Context compaction (full / trimming / compaction)

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Replay compaction dựng timeline từ lượt điều tra thật; probe, harness, verify và scorer chạy từ Git folder trên Databricks. Không dùng JSON cohort/output local hoặc upload notebook rời để tái hiện. Xem [luật hiện hành](../.agents/rules/execution-evidence.md) và [chốt baseline S09](../artifacts/sprint-9/t13-close/closeout.md) (ma trận gate + lệnh mở lại từng nhánh).

Hồ sơ ghi lại nhánh local cũ và nhánh **platform** đã chạy thật trên
notebook compute: cohort ba mode, ref-verify với checkpoint và trace
một lượt inference. Các kết quả đối chiếu với evidence S08-T01..S08-T07 và các lượt
live `s08-t07-live/` / `s08-t05-live/` / `s08-t06-live/` (đều PASS c1r1);
bản ghi nhánh chặn cũ `s08-t07/` giữ nguyên như lịch sử; lượt chạy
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
Các lệnh notebook ở mục 8.3 là lệnh **đã thực thi trong các lượt live
đã review** (mỗi verdict truy được về output job/notebook thật của
chính lượt đó); phần chưa chạy — chất lượng câu trả lời model, cấp
citation thật qua S04, hành vi sau TTL — ghi `chưa xác minh` kèm
điều kiện mở lại, không trình bày kỳ vọng thành quan sát.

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
| `platform` — cohort ba mode trên compute (G0-platform/G2) | **Đạt trong phạm vi cohort đã định nghĩa** (PASS c1r1) | S08-T07-live: 2 job notebook serverless `TERMINATED/SUCCESS` độc lập (`s08-t07-live-cohort-20261212T120821Z`, `…T120953Z`), notebook tự đọc checkpoint A v1 9/9 trong TTL, dựng ba mode tại runtime; oracle chấm ngoài **43/43**; model không được gọi ở lượt này |
| `platform` — ref-verify neo checkpoint (G1/G2) | **Đạt trong phạm vi đã định nghĩa** (PASS c1r1) | S08-T05-live: 2 job serverless `TERMINATED/SUCCESS` (`s08-t05-live-refverify-20261212T122545Z`, `…T122710Z`), ref-only neo vào checkpoint live `REFONLY_VERIFIED_OPEN_NOT_FACT` + 7/7 probe phủ định bị chặn, cohort fixture 9/9; scorer ngoài **28/28**; cấp citation thật qua S04 chưa chạy (`citation_granted=false` mọi hàng) |
| `platform` — model-trace với input COMPACT đã pin | **Đạt trong phạm vi một lượt gọi đã ủy quyền** (PASS c1r1) | S08-T06-live: đúng 1 inference trên compute với payload 1336B đã khớp pin trước khi gọi; usage runtime prompt/completion/total **573/64/637**, `finish_reason=length`, output quan sát 0 byte dưới cap 64 — **chất lượng câu trả lời chưa được chấm** (cần lượt gọi mới có ủy quyền, cap lớn hơn) |

Hệ quả: phần đã thực hành thật gồm preflight local + CLI-observed
(kể cả readback hàng checkpoint qua driver), đặc tả, fixture/oracle,
harness/truy nguồn/đo lượng local đủ ba mode, cộng thêm ba lượt
platform trên compute ở bảng trên — mỗi verdict có quan sát từ
output job của chính lượt đó. Bản ghi nhánh chặn `s08-t07/`
(PASS c1r2) giữ nguyên như lịch sử trước khi cổng G0-platform/G2
được ủy quyền mở. Phần vẫn `chưa xác minh`: chất lượng nội dung
câu trả lời model (output lượt duy nhất rỗng dưới cap 64), cấp
citation thật qua cổng S04, hành vi sau mốc TTL
`2026-12-13T08:58:23Z` (chưa tới mốc khi các lượt live đọc), và
phép đo gồm tool schemas/system prompt runtime thật (payload
platform ở đây là COMPACT từ checkpoint synthetic đã pin, không
phải input live-run đầy đủ). Không số local nào của T03–T06 được
trình bày như quan sát compute, và không payload local nào được
nạp làm bằng chứng platform: ba input đều dựng tại runtime trên
compute từ fixture/pin đã đóng băng.

## 2. Danh tính đóng băng đối chiếu trước mọi bước

Chốt pin trước khi nhìn kết quả; lệnh lệch pin thì dừng, không chạy
tiếp để "xem sao" (mục 4, tín hiệu dừng).

| Hạng mục | Pin |
| --- | --- |
| HEAD repo | `7ee52fe6d39428be994618a3480b43c22ce3b12f790b349fccd0053ed248d922` (branch `main`) — khớp mốc đóng Sprint 7 |
| HEAD các lượt live platform | `ae7d6d29ac06c5aec2c53cc1531ca55727f5374ccc255a043f98bdc27e05a149` (branch `main`) — pin S04 `3afc2878` và đóng S07 `7ee52fe` đều là ancestor; khác biệt so với pin đóng S07 chỉ gồm docs/plan, không đổi seam/projector (khai trong matrix từng lượt live) |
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
| `s08-t07-live/cohort_notebook.py` | `630d987c666a3373dd76b490a09a8bdc180bc27747d93cbab4074f6cd25df413` |
| `s08-t07-live/submit_job.py` | `340554d4aeabb4dc27833b51d243313b0dd8e3db7a055ca0435b66202654d191` |
| `s08-t07-live/build_cohort_notebook.py` | `2f2835cd12a577f85d46f80398f1bcdf9a61c8f19c8dd69482954437fb8106fa` |
| `s08-t07-live/score_platform.py` | `86c798a413b9acd01fbae9bd14a66bd58d090624d0902fa8606d343d4cad9ae5` |
| `s08-t05-live/refverify_notebook.py` | `74c88285bfdc8ede6c2baf590de1c83413538ae8fa9a89221b86fac90d71b5c8` |
| `s08-t05-live/submit_job.py` | `13a2d6c2615630f29828a21131757808edf5e83d378e679363100dec6017f380` |
| `s08-t05-live/build_refonly_notebook.py` | `cb6d4b57b51f5006fb83af469232236854b7ac057c13cd4095d0ebe9e16d3080` |
| `s08-t05-live/score_refverify.py` | `3a901c8af77592723aa0392297159b7bfe62843adb45f1b4184b5d32e8fb6a47` |
| `s08-t05-live/freshcheck.py` | `ff3d945aef1d57c40bdb6e321e5ba4e24e26a0d5d82a23301dcd7ac336040eb9` |
| `s08-t05/refonly.py` | `bde92ce7abf84153a0d5b866ecad7a3a38fba73e6d5a491f8139173672eb823c` |
| `s08-t06-live/model_notebook.py` (run4, lượt inference) | `ca800461e265757e9d9c755a552a33829d838c27c22b5929b80897d68fcdfde5` |
| `s08-t06-live/submit_job.py` | `db84e7fd49674e03be9721916a8c4af276ca9d699ce239113ca995ac098255df` |

Pin riêng của các lượt live (đối chiếu trước khi đọc kết quả platform):

| Hạng mục | Pin / quan sát chốt |
| --- | --- |
| Cohort (T07-live) | Job `s08-t07-live-cohort-20261212T120821Z` và `…T120953Z`, đều `TERMINATED/SUCCESS`, serverless env v3; notebook sha ở bảng trên; nguồn trích nguyên văn: projector `verify_projection.py` `6ab11316…234d`, boundary/dispositions `harness.py` `8b48944c…6793`, fixture `8c95239c…3875`; deps `databricks-sdk==0.175.0`, `psycopg[binary]` |
| Ref-verify (T05-live) | Job `s08-t05-live-refverify-20261212T122545Z` và `…T122710Z`, đều `TERMINATED/SUCCESS`; notebook sha ở bảng trên; nguồn: projector/trace/refonly như trên; cùng deps như cohort |
| Model-trace (T06-live) | Job inference `s08-t06-live-model-20261212T123849Z` (`TERMINATED/SUCCESS`); payload COMPACT pin từ `s07-t06-live/results.json` mode `resume_with_memory`: **1336 byte / 474 token tham chiếu cl100k_base**, sha256 tổng `259258b751578c0a981179788e7e59f16a9f23a43697e88ae44ff8e133a01f30` (background 305B `90d687dd…dc2f`, memory 1006B `90dadb00…31ba3`, 1 ref, 1 hypothesis OPEN, span 128) — khác tokenizer runtime (usage 573/64/637), báo riêng |
| Checkpoint neo (mọi lượt live) | A v1, record sha `chk1_4d88a19b7523aa0d19eed2b2cc5993b9a02d5b12c0077643a8d1e40860b3920d`, scope sha `sc1_7e25b7cc8df591c3d14e181d8758e07e70b3bbdb667cbd0a7a105024a47f6d2a`, hết hạn `2026-12-13T08:58:23Z`; mọi lần đọc trong các lượt đều tươi, không cần ghi mới |

Cách kiểm trên máy mới, sau khi lấy cây `artifacts/sprint-8/`:

```bash
sha256sum artifacts/sprint-8/s08-t03/fixture.json artifacts/sprint-8/s08-t03/manifest.json artifacts/sprint-8/s08-t02/verify_projection.py artifacts/sprint-8/s08-t04/harness.py artifacts/sprint-8/s08-t05/trace.py artifacts/sprint-8/s08-t06/measure.py
```

Lệch bất kỳ hash nào trong bảng thì dừng: bản copy không đúng pin,
không chạy tiếp và không tự sửa pin cho khớp.

Mốc TTL nửa mở `[created, expires)`: tại đúng `expires` checkpoint
là `STALE/EXPIRED`, nạp 0 — hành vi đúng hợp đồng, không phải lỗi
auth. Qua mốc đó chỉ mở lại bằng checkpoint tươi theo guide
Sprint 7 §8.2 với ủy quyền ghi riêng (mục 8.2). Hệ quả cụ thể cho
từng bề mặt sau mốc: pha `read` CLI cho `fresh_at_read=false`; cả
ba notebook live dừng ở checkpoint gate (cohort/ref-verify không
chạy trace/replay, model-trace không dựng payload) và không phát
sinh inference nào — đây là cấu trúc cổng đã ghi trong notebook,
chưa được quan sát trực tiếp vì mọi lượt live đều đọc trước mốc.
Không tự gia hạn hay đọc số cũ thành quan sát tươi.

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
  (T07 bản chặn PASS c1r2, giữ làm lịch sử); các lượt live
  T07-live/T05-live/T06-live đều PASS c1r1 cho `platform` trong
  phạm vi định nghĩa của từng lượt (mục 1, 8.3); A6 là guide này
  chờ review c2r1. Phần `platform` còn `chưa xác minh`: chất lượng
  câu trả lời, cấp citation thật qua S04, hành vi sau TTL.
- `local` chỉ chứng minh logic/hợp đồng trên fixture synthetic;
  `CLI-observed` chỉ chứng minh cloud state/shape/readback. Chỉ
  quan sát từ chính job/notebook (mục 8.3) mới chứng minh
  identity, dispatch và hành vi runtime đích trong phạm vi đã
  chạy; không suy từ profile CLI sang notebook.

## 8. Lệnh mở lại platform từ G0/G1/G2

### 8.1 Kiểm lại G0/G1 read-only (đã thực thi ở T07 và các lượt live; tái lập từ bản copy)

Trước mọi thao tác live, kiểm lại lab và hàng checkpoint bằng
đúng đường đã chạy ở S08-T07, luôn từ thư mục lượt mới (cơ chế
copy-probe; đầu ra không ghi đè evidence T01/T07). Thư mục lượt
mới phải là **con trực tiếp** của `artifacts/sprint-8/`: driver
suy repo root theo độ sâu đó (`parents[2]`) để nạp module
`verify_example` đã pin — lồng sâu hơn một cấp sẽ hỏng import
trước khi chạm cloud (đã quan sát ở lượt kiểm c2 của T08). Pha
`read` ghi `g3-readback-results.json` cạnh chính bản copy đã
chạy, nên tuyệt đối không chạy từ script gốc trong thư mục đã
review (sẽ ghi đè readback của lượt đó):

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
  đồng. Không tự gia hạn; mở lại theo mục 8.2. Trong TTL, lệnh
  này đã được kiểm lại ở lượt c2 của T08 lúc
  `2026-12-12T12:44:45Z`: rc=0, `ok=true` 9/9,
  `fresh_at_read=true`, hash khớp pin mục 2 (chi tiết ở
  `s08-t08/rerun-results.md` mục c2).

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

### 8.3 Đã thực thi trên notebook compute (đã review): cohort, ref-verify, model-trace

Ba lượt dưới đây đã chạy thật theo ủy quyền riêng từng lượt (job
serverless một lần, notebook tự xác minh identity từ runtime,
tự đọc checkpoint A v1 trong TTL, dựng input tại runtime từ
fixture/pin — không nạp payload serialize từ máy dev, không nạp
oracle vào notebook). Lệnh là **đúng chữ** đã chạy ở các lượt
live (đối chiếu `matrix.md` của từng thư mục); chạy lại cần ủy
quyền live mới, ghi vào thư mục lượt mới, và chỉ trong TTL của
record neo (không còn tươi thì mục 8.2 trước).

**Cổng đã đi ở cả ba lượt** (đây là năm mảnh mở lại của bản chặn
T07, nay đã đóng trong phạm vi từng lượt): (1) ủy quyền riêng cho
thao tác live notebook; (2) đường dispatch đã duyệt — submitter
nộp job một lần qua Jobs API, task `notebook_task` trên serverless
environment v3, mỗi lần nộp tạo đúng một workspace folder theo
mốc thời gian (`import overwrite=false`), không cluster/job lâu
dài; (3) identity từ notebook runtime — Spark/SDK `current_user`
đạt, chỉ boolean dạng được ghi, không suy từ profile CLI; (4)
model route chỉ ở lượt T06-live, đúng một inference, các lượt
hụt client khai báo riêng ở mục dưới; CLI trong notebook bị chặn
đúng thiết kế (không profile/token) nên đường đọc checkpoint là
SDK postgres + psycopg; (5) checkpoint tươi cùng một version/hash
ở mọi lần đọc.

#### 8.3.1 Cohort ba mode (S08-T07-live, PASS c1r1)

```bash
mkdir -p artifacts/sprint-8/s08-t07-live
cp artifacts/sprint-8/s08-t01/probe.py artifacts/sprint-8/s08-t07-live/probe.py
cp artifacts/sprint-7/s07-t04-live/live.py artifacts/sprint-8/s08-t07-live/live.py
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run python artifacts/sprint-8/s08-t07-live/probe.py --cli
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run python artifacts/sprint-8/s08-t07-live/auth_probe.py
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run --with "psycopg[binary]" python artifacts/sprint-8/s08-t07-live/live.py g2
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run --with "psycopg[binary]" python artifacts/sprint-8/s08-t07-live/live.py g3
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run --with "psycopg[binary]" python artifacts/sprint-8/s08-t07-live/live.py read

uv run python artifacts/sprint-8/s08-t07-live/build_cohort_notebook.py
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run python artifacts/sprint-8/s08-t07-live/submit_job.py \
    --file artifacts/sprint-8/s08-t07-live/cohort_notebook.py --name cohort \
    --run-prefix s08-t07-live-cohort --output cohort-platform-results.json \
    --dependencies "databricks-sdk==0.175.0,psycopg[binary]"
uv run python artifacts/sprint-8/s08-t07-live/score_platform.py
```

- Quan sát đã review: hai job độc lập `TERMINATED/SUCCESS`;
  FULL@8192 `OK` 5619B, TRIM@4600 `OK_WITH_LOSS` 4218B mất 6 có
  sổ, COMPACT@4600 `OK_WITH_LOSS` 4438B mất 3 có sổ, FULL@4600 và
  COMPACT@256 `STOP_CAP_EXCEEDED` gaps đủ 12; lặp lại/đảo đầu vào
  hash giống hệt; scorer ngoài đối chiếu từng mode bằng hash và
  áp oracle lên disposition platform: **43/43**. Model không được
  gọi ở lượt này.

#### 8.3.2 Ref-verify neo checkpoint (S08-T05-live, PASS c1r1)

```bash
mkdir -p artifacts/sprint-8/s08-t05-live
cp artifacts/sprint-8/s08-t07-live/submit_job.py \
  artifacts/sprint-8/s08-t05-live/submit_job.py

env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run --with "psycopg[binary]" \
  python artifacts/sprint-8/s08-t05-live/freshcheck.py

uv run python artifacts/sprint-8/s08-t05-live/build_refonly_notebook.py

env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run python artifacts/sprint-8/s08-t05-live/submit_job.py \
    --file artifacts/sprint-8/s08-t05-live/refverify_notebook.py --name refverify \
    --run-prefix s08-t05-live-refverify --output refverify-platform-results.json \
    --dependencies "databricks-sdk==0.175.0,psycopg[binary]"
env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run python artifacts/sprint-8/s08-t05-live/submit_job.py \
    --file artifacts/sprint-8/s08-t05-live/refverify_notebook.py --name refverify \
    --run-prefix s08-t05-live-refverify --output refverify-platform-results-run2.json \
    --dependencies "databricks-sdk==0.175.0,psycopg[binary]"

uv run python artifacts/sprint-8/s08-t05-live/score_refverify.py
```

- Quan sát đã review: checkpoint gate 9/9 trong notebook; ref-only
  neo trực tiếp vào checkpoint live đạt
  `REFONLY_VERIFIED_OPEN_NOT_FACT` (checkpoint không có mục FACT
  nên dạng citable chỉ được chứng minh ở cohort fixture G3: 9/9
  truy sạch, gồm 6 `SUITABLE_CURRENT`); 7/7 probe phủ định
  neo-checkpoint và 11/11 probe cohort đều `TRACE_FAILED` +
  không citable; hai lượt giống hệt trừ mốc đọc; scorer ngoài
  **28/28**. Cấp citation thật qua S04 **chưa chạy**:
  `citation_granted=false` ở mọi hàng là chủ đích thiết kế này.

#### 8.3.3 Model-trace một inference (S08-T06-live, PASS c1r1) — cần ủy quyền mới để chạy lại

```bash
mkdir -p artifacts/sprint-8/s08-t06-live
cp artifacts/sprint-8/s08-t07-live/submit_job.py artifacts/sprint-8/s08-t06-live/submit_job.py

env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run --with "psycopg[binary]" python artifacts/sprint-8/s08-t07-live/live.py read

env -u DATABRICKS_HOST -u DATABRICKS_TOKEN -u DATABRICKS_WAREHOUSE_ID \
  uv run python artifacts/sprint-8/s08-t06-live/submit_job.py \
    --file artifacts/sprint-8/s08-t06-live/model_notebook.py --name modeltrace \
    --run-prefix s08-t06-live-model --output model-platform-results.json \
    --dependencies "databricks-sdk==0.175.0,psycopg[binary],tiktoken,openai,httpx"
```

Cảnh báo đúng chữ của lượt gốc: lệnh `live.py read` trên ghi
`g3-readback-results.json` cạnh script nguồn — bản đã nộp khi
chạy lại **không** dùng đường này trực tiếp lên thư mục đã
review; dùng bản copy ở mục 8.1 trong thư mục lượt mới (bản
đọc tươi của lượt này nằm ở `freshcheck-cli-results.json`).

- Quan sát đã review: notebook chỉ gọi model khi payload dựng
  lại khớp pin (1336B/474 token tham chiếu) — cổng khớp ở cả 4
  lượt job; ba lượt đầu hỏng ở dựng client trước mọi HTTP tới
  model (0 inference, đã khai ở `build-manifest.json`); lượt
  inference duy nhất: 1 choice, usage runtime **573/64/637**,
  `finish_reason=length`, output 0 byte dưới cap 64,
  `checkpoint_bytes_to_model=0`. **Chất lượng câu trả lời chưa
  được chấm** — muốn đánh giá nội dung cần ủy quyền lượt gọi
  mới với cap lớn hơn; không suy từ usage hay output rỗng.

#### Phần còn thiếu và điều kiện mở lại

1. **Chất lượng câu trả lời model** — cần ủy quyền lượt gọi mới
   (lượt T06-live đã dùng đúng 1 inference), cap đầu ra lớn hơn
   64, chấm nội dung trên chính lượt compute đó.
2. **Cấp citation thật qua cổng S04** — cần lượt chạy nối ref đã
   verify vào đường issuance; mọi hàng hiện tại giữ
   `citation_granted=false` đúng thiết kế ref-verify.
3. **Hành vi sau TTL** `2026-12-13T08:58:23Z` — checkpoint tươi
   theo mục 8.2 với ủy quyền ghi riêng, đo lại mọi số trong cửa
   sổ mới; không dán số của cửa sổ cũ thành quan sát mới.
4. **Input live-run đầy đủ** (tool schemas/system prompt thật) —
   cần fixture/runtime đích có các thành phần đó; payload đã
   chạy là COMPACT synthetic từ checkpoint đã pin.

Thiếu quyền/quota/compute/route ở mảnh nào thì dừng tại mảnh đó,
ghi `chưa xác minh` cho phần còn thiếu. Lượt mở lại luôn ghi
thư mục mới, giữ nguyên evidence đã review.

## 9. Giới hạn và phần chưa kiểm chứng

- Định nghĩa fixture và thuật toán chiếu là synthetic: không có
  tool schema/system prompt runtime thật trong phép đo local hay
  trong payload platform đã chạy (phần cố định ở T06 nhỏ hơn input
  live-run thật), token tham chiếu là `cl100k_base` ngoại tuyến
  (`null` ở local); usage runtime 573/64/637 của lượt T06-live là
  thước riêng của runtime, báo song song không trộn với 474.
- "Đọc lại nguồn" ở T05 local là đọc ngược về mục nguồn đã pin
  trong fixture; trên platform (T05-live) ref được dựng và trace
  tại runtime từ checkpoint live + cohort fixture đã pin — vẫn
  không phải guard Gold/Databricks, và probe cổng S04 dùng
  envelope stub. Cấp citation thật qua S04 chưa chạy.
- Đã kiểm chứng trên platform trong phạm vi từng lượt live:
  identity/quyền đọc/dispatch của notebook runtime, route model
  từ notebook cho đúng một inference. Vẫn `chưa xác minh`: chất
  lượng câu trả lời (output rỗng dưới cap 64, cần lượt gọi mới có
  ủy quyền), độ trễ/chi phí thật ở quy mô vận hành, hành vi khi
  compaction làm kết quả điều tra kém đi với model thật, và mọi
  hành vi sau TTL checkpoint.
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
| S08-T07 | `s08-t07/probe.py`, `live.py`, `probe-results.json`, `g2-results.json`, `g3-results.json`, `g3-readback-results.json`, `matrix.md`, `summary.md` (`review-c1-r1.md`, `review-c1-r2.md` PASS nhánh chặn) | CLI-observed Đạt; platform chưa xác minh tại lượt đó — **giữ làm lịch sử nhánh chặn**, không sửa |
| S08-T07-live | `s08-t07-live/cohort_notebook.py`, `cohort-platform-results.json` (+run1), `oracle-score-results.json`, `build-manifest.json`, `matrix.md`, `summary.md` (`review-c1-r1.md` PASS) | platform cohort Đạt trong phạm vi đã định nghĩa: 2 job SUCCESS, oracle ngoài 43/43 |
| S08-T05-live | `s08-t05-live/refverify_notebook.py`, `refverify-platform-results.json` (+run2), `score-results.json`, `freshcheck-results.json`, `build-manifest.json`, `matrix.md`, `summary.md` (`review-c1-r1.md` PASS) | platform ref-verify Đạt trong phạm vi đã định nghĩa: 2 job SUCCESS, scorer 28/28; S04 issuance chưa chạy |
| S08-T06-live | `s08-t06-live/model_notebook.py`, `model-platform-results.json` (+run1–run3 hụt client), `freshcheck-cli-results.json`, `build-manifest.json`, `matrix.md`, `summary.md` (`review-c1-r1.md` PASS) | platform model-trace Đạt trong phạm vi một inference: usage 573/64/637, output 0 byte dưới cap 64 — chất lượng chưa chấm |
| S08-T08 | `docs/sprint-8-reproduction.md` (guide này) + `s08-t08/index.md`, `rerun-results.md`, `probe.py` (bản copy), `probe-results.json`, `rerun-raw.log`, `hashes-before.txt`, `summary.md` (`review-c1-r1.md`, `review-c1-r2.md` giữ nguyên) | local: lượt mẫu đã chạy thật (mục 4); c2: guide đồng bộ verdict platform đã review + kiểm lại read-only trong TTL (mục 8.1) |
