# Sprint 5 — Mở rộng dữ liệu có cấu trúc và phi cấu trúc

> **Kế hoạch lịch sử.** Giữ gate hiệu chuẩn đã duyệt; hướng dẫn `data/`, `CLI-first` và nhãn ngoài workspace không còn hiệu lực. Replay theo [luật hiện hành](../../.agents/rules/execution-evidence.md) và [S09](sprint-9.md).

**Trạng thái: SPRINT ĐÃ ĐÓNG (2026-12-11).** T01–T13e đóng, mọi review PASS (T13c PASS vòng 2 dưới gate chunk đã sửa). Live: Bronze 32.024, Silver đúng 24 quarantine thiết kế, corpus v2 108/64, Gold 36/36, holdout 8/15 trong dải, freeze `cc407677`, snapshot `90d6c2d9`. Guide `docs/sprint-5-reproduction.md`.

## Vì sao có sprint này

S02 và S03 đã làm đúng **cơ chế**, nhưng dữ liệu chỉ là fixture: corpus 3 `document_id` (5 file revision), body ngắn một section không heading; 6 service, 4 cạnh phụ thuộc, **1 incident/batch**, 3 metric, cửa sổ 45 phút. Mẫu và độ đa dạng đó **chưa đủ để phân biệt chất lượng các cấu hình** retrieval hay context budget: khác biệt giữa các phương pháp nằm trong nhiễu.

S05 nâng dữ liệu lên mức đủ để các milestone sau trả lời được câu hỏi của context engineering: *context nào cần, lấy từ đâu, đưa vào lúc nào, giữ bao lâu*. Sprint này **không** đổi agent, không tạo index, không chấm chất lượng trả lời.

## Hiện tại và mục tiêu v2

Số liệu hiện tại đọc từ code (`src/synthetic_incidents/generator.py:169-215`, `catalog.py:12-32`, `scenarios.py:74-214`, `config.py:16-27`) và hồ sơ S03 — không phải ước lượng.

| Hạng mục | Hiện tại | Mục tiêu v2 (chốt lại ở T01) |
| --- | --- | --- |
| Topology | 1 environment, 6 service, 4 cạnh | 8 service, ≥10 cạnh, có alias dùng lại theo thời gian; **giữ 1 environment mặc định** để scope S04 không đổi |
| Service ID | canonical, không alias | canonical ID + bảng alias/interval resolve được; alias không thay ID trong payload |
| Incident / cutoff | 1 incident/batch, 3 walkthrough, cửa sổ 45 phút, cadence 5 phút | 24 incident: 8 đủ chứng cứ, 8 thiếu, 8 nhiễu-giải-được; horizon ≥6 giờ, cadence 1 và 5 phút; mỗi incident 1–2 cutoff Gold được publish và đọc lại |
| Metric | 3 tên (~90 sample/scenario) | 12–16 tên × 8 service, unit canonical (`ms`, `ratio`, `requests_per_second`), late-arriving, missing window, duplicate rate theo thiết kế |
| Log / alert / deployment | 1–2 mỗi scenario | Hàng chục mỗi incident, có retry replay, offset thật ở Bronze, deployment + rollback |
| Trace / span | 1–2 trace, 4–7 span | Nhiều trace; partial coverage có trạng thái coverage tường minh; orphan thật vẫn bị quarantine |
| Corpus | 3 `document_id`, 5 revision, 1 section, body ngắn (dưới 300 B/body) | 50–80 `document_id`, mỗi tài liệu 3–8 section (đếm heading cấp 1–3 theo contract), 1–3 revision/tài liệu; **chỉ tiêu 80–160 file là mục tiêu riêng**, không suy ra từ phép nhân; có tài liệu vượt **một ngân sách context đã khai báo** |
| Chunk | 5 unit ở `section`, `600 B`, overlap `0` | 150–640 section trước revision; chunk theo cấu trúc, giữ heading/span; báo p50/p95/max byte và token ước lượng theo phương pháp đã pin |
| Bộ câu hỏi | 1 case có evidence + 2 expected-empty | 60–120 case, chia track và nhóm, có dev/holdout, nhãn evidence key ngoài workspace |
| Calibration | Chưa có dải mục tiêu | Baseline lexical `k=3` (đối chứng S03) đo trên **dev**, hit@3 ∈ **[0.50, 0.85]** — dải đã được chủ dự án duyệt 2026-12-10, dùng làm gate hiệu chuẩn |

## Nguyên tắc dữ liệu khó nhưng không mâu thuẫn

1. **Confuse, không conflict.** Không có hai revision hiện hành chồng lấn của *cùng* `document_id` (quy tắc S03). Mỗi **case có scope đầy đủ** phải có một kết luận được chứng minh — có thể bằng nhiều đoạn/nguồn — hoặc thiếu đúng **một điều kiện chứng cứ đã định**. Mâu thuẫn cố ý chỉ nằm trong fixture âm, không nằm trong corpus nghiệm thu.
2. **Vai trò chứng cứ phải rõ.** Runbook hiện hành và postmortem lịch sử có thể cùng service/topic và đều còn hiệu lực; postmortem là **bối cảnh**, không phải bằng chứng cho sự cố hiện tại. Đây là bẫy *nhầm vai trò*, không phải xung đột revision.
3. **Mọi bẫy có đường giải.** Mỗi dòng bẫy gắn với khóa chứng cứ hợp lệ, khóa bị loại và kết quả mong đợi; nếu không, case đó là `INSUFFICIENT_EVIDENCE` có nhãn.
4. **Nhãn ngoài workspace.** Ground truth, nhãn đoạn/span và danh sách case chỉ ở `data/` (ignored) hoặc kho riêng.
5. **Tất định và không đổi ABI đọc.** Cùng seed + config tái tạo đúng bytes/hash; v2 là batch mới + `manifest_version` mới; schema đọc hiện tại (kind `RUNBOOK`/`POSTMORTEM`, service ID canonical, unit canonical, khóa evidence) **giữ nguyên**.
6. **Độ khó đo được.** Không có ngưỡng cảm tính: mọi tuyên bố "đủ khó/đủ nhiễu" phải có phép đo, tỷ lệ và mẫu số.

## Tiêu chí nghiệm thu

| ID | Yêu cầu | Bằng chứng kiểm được |
| --- | --- | --- |
| A1 | Dữ liệu cấu trúc đủ lớn, đúng grain và có bẫy thật. | Báo cáo theo grain: số ID phân biệt, số row raw/valid/quarantine/in-scope, số cạnh, cadence, horizon, số deployment/alert transition/trace/span và phân bố theo incident. Mỗi bẫy có bảng: khóa chứng cứ hợp lệ, khóa bị loại, kết quả mong đợi. Case thiếu chứng minh **mắt xích vắng kiểm được**, không đòi root cause. |
| A2 | Corpus đủ lớn và đúng cấu trúc cho thử nghiệm chunking/retrieval. | Báo riêng số `document_id`, số revision/file, số section (theo rule heading cấp 1–3), số chunk; p50/p95/max byte và token theo phương pháp đã pin. Ít nhất 1 tài liệu vượt ngân sách context đã khai báo, và bằng chứng quyết định vẫn lấy được qua các unit hợp lệ. |
| A3 | Không mâu thuẫn trong cùng scope/cutoff; vai trò chứng cứ không lẫn. | (a) Validator interval chứng minh không có revision hiện hành chồng lấn cùng `document_id`; (b) mỗi case scope đầy đủ có duy nhất một kết luận được chứng minh, hoặc thiếu đúng một điều kiện đã định; (c) audit độc lập kiểm ngữ nghĩa: runbook/postmortem đúng vai trò, không tài liệu nào chứa hai chỉ dẫn trái nhau. |
| A4 | Bộ case có schema chấm được, không chỉ là câu hỏi. | Mỗi case có `track` (structured/retrieval/mixed), answerability tầng điều tra, scope/cutoff, chứng cứ bắt buộc (khóa quan sát **hoặc** revision + span), distractor/gap; 60–120 case, quota theo track và coverage bẫy được chốt **trước** khi sinh; dev/holdout chia theo incident hoặc họ tài liệu, không chia các revision gần trùng. |
| A5 | Độ khó được hiệu chuẩn và đóng băng trước khi nhìn kết quả cuối. | Freeze trước khi chạy: `(batch_id, manifest_version, snapshot_sha256)` + config, query/scope, `k=3`, metrics và expected span; đường chạy phải **truyền filter pin vào `QueryScope`** (notebook baseline hiện không truyền `filters`) — thiếu filter thì không tính là đo. Span/revision verify trên source bytes; config bỏ sót coverage tính là miss, không đòi mọi span nằm trong một chunk. Track structured chấm bằng truy vấn đối chứng; retrieval leg chấm bằng scorer S03 trên export body-free. Báo: hit@3, recall@3, tỷ lệ lấy **đủ** tập chứng cứ bắt buộc, `empty_correct`/false-positive chỉ cho expected-empty thật, `PARTIAL`/`ERROR` tách riêng, và **0 hit ngoài scope/as-of**. Nếu sửa dữ liệu sau calibration: tạo freeze/comparison ID mới, giữ bản cũ, chạy lại oracle trên batch mới trước holdout. Lượt notebook chia theo cutoff/config, tối đa 20 query/lượt. |
| A6 | Nội dung độc hại trong dữ liệu không có hiệu lực. | Sentinel vô hại được **retrieve và giao như dữ liệu** trong corpus và log/tool result; dùng runtime S04 **không đổi** để kiểm scope, call/role, allowlist và projection trước export; kiểm cả notebook output, log, export và media. Không đưa nhãn thật vào phép thử. Task thực thi: T12 (kiểm projection offline) và T13c (live smoke). |
| A7 | Tương thích v1 ở mức đọc, không đổi ABI. | Không bump hằng version, không thêm kind/cột manifest làm đổi fingerprint v1. Pin fixture v1 và so fingerprint, khóa, span UTF-8 và hash trên cùng config trước/sau; v2 dùng selector riêng. Kiểm riêng: v1 **còn đọc được** (bắt buộc) và v1 **ingest lại bằng code v2** (chỉ cam kết nếu thực sự test). Smoke S04 nguyên trạng trên v1/v2: `obs1_`/`chk1_`, citation, cursor, `HIT/EMPTY/PARTIAL/ERROR`, denied scope; native tắt. Ngoại lệ ABI (nếu buộc) phải là quyết định riêng được duyệt, không tự áp dưới gate này. |
| A8 | Người học tái tạo được từ zero, có bằng chứng. | Batch mới trong namespace có sẵn, phiên Serverless sạch, stage vào Volume theo allowlist, **đọc lại từng stage**, rerun chính xác và so key/business hash/file hash trước–sau cho v1/v2 (không đòi timestamp vận hành giống). Ghi `run_id`, identity runtime, import/version, branch/full SHA/status, hash allowlist; guide có lệnh, tham số, seed, kỳ vọng và media UI đúng thứ tự. |

## Bất biến thiết kế

- **Không đổi ABI đọc.** Ưu tiên mở rộng *dữ liệu* trên schema hiện có: giữ `RUNBOOK`/`POSTMORTEM`, service ID canonical, unit canonical (`ms`, `ratio`, `requests_per_second`); đổi unit ngoài các giá trị này là ngoại lệ ABI phải được duyệt riêng. Nếu buộc đổi ABI, version hóa mặt đọc/parser minh bạch và không sửa schema/khóa v1 tại chỗ.
- **Silver UTC là chuẩn.** Offset thật nằm ở Bronze; Silver chuẩn hóa UTC. Chuyển đơn vị phải tường minh (`s → ms` với precision đã định), không để tool phải so chuỗi raw.
- **Unit lưu phải là unit Silver chấp nhận.** `silver.py` từ chối `count/s`; request rate dùng `requests_per_second`, latency `ms`, ratio `ratio`. `count/s` chỉ là ký hiệu mô tả trong tài liệu, không phải unit lưu.
- **Retry là replay, không phải dedupe theo `correlation_id`.** Nhiều event hợp lệ có cùng correlation; replay được nhận diện bằng cùng key/version/hash.
- **Partial trace hợp lệ khác orphan.** Dùng span cha hiện diện ở Silver nhưng chưa visible tại cutoff, hoặc trạng thái coverage riêng đã duyệt; orphan thật vẫn bị quarantine.
- **Gold không khóa theo `batch_id`.** Khóa snapshot là incident/cutoff; lineage từ nhiều batch hợp lệ là chủ ý. Batch mới không tự chứng minh cô lập Gold.
- **As-of không đổi.** `source_available_at_utc <= cutoff`, `valid_from <= cutoff < valid_to`; phân biệt "đã hiệu lực nhưng chưa available" với "đã available nhưng chưa hiệu lực"; source correction đến muộn giữ `available_at` thật.
- **Alias resolve theo thứ tự:** environment → interval hiệu lực → availability, rồi mới dùng canonical ID.
- **Endpoint mới chỉ khảo sát.** `b004a9fc-51ff-4cfd-a6fa-e3b3b3f56812` (`ai-incident-endpoints`) chưa có index; S05 chỉ ghi điều kiện/quota/ngân sách embedding. **Không tạo index**; native/hybrid/rerank chưa được gán milestone, sẽ chốt sau S05.
- **Fast-loop S04-T16 không áp dụng cho S05.** Mọi checkpoint/sync theo route đầy đủ.

## Danh mục bẫy và đường giải

Mỗi dòng phải có: khóa chứng cứ hợp lệ, khóa bị loại, kết quả mong đợi, và ít nhất một case trong bộ eval.

| Nhóm | Bẫy | Đường giải kỳ vọng |
| --- | --- | --- |
| Cấu trúc | Đơn vị khác nhau giữa hai nguồn | So theo unit canonical sau khi Silver chuẩn hóa; không so chuỗi raw |
| Cấu trúc | Timestamp lệch múi giờ | Offset thật ở Bronze, Silver UTC; kiểm UTC sau biến đổi |
| Cấu trúc | "Đã hiệu lực nhưng chưa available" và ngược lại | Lọc bằng hai điều kiện riêng; kiểm cả hai phía của cùng cutoff pair |
| Cấu trúc | Telemetry đến muộn / source correction | Lọc theo availability; snapshot cũ phải không đổi khi dữ liệu mới đến |
| Cấu trúc | Retry replay | Khóa nguồn/version/hash; không dùng `correlation_id` làm khóa dedupe |
| Cấu trúc | Gap theo phút | Cần cadence + cửa sổ dự kiến; trả gap, không coi là 0; Gold hiện chỉ báo thiếu cả một loại telemetry |
| Cấu trúc | Top-N bị cắt / phân trang | Có `has_more`/cursor hoặc truy vấn đối chứng; bằng chứng có thể nằm ở trang kế; dừng giữa chừng không được coi là complete/empty |
| Cấu trúc | Mốc thời gian bằng nhau | Tie-break ổn định, tuyên bố trong contract truy vấn |
| Cấu trúc | Alias dùng lại theo thời gian | Resolve environment → interval → availability → canonical ID |
| Cấu trúc | Deploy gần thời điểm lỗi | Tương quan không phải nhân quả; cần nguồn thứ hai |
| Cấu trúc | Incident trải hai service | Scope quyết định nguồn hợp lệ; kiểm cạnh phụ thuộc theo thời gian |
| Cấu trúc | Partial trace | Trạng thái coverage tường minh; orphan thật bị quarantine |
| Phi cấu trúc | Runbook hiện hành vs postmortem lịch sử | Vai trò chứng cứ: bối cảnh ≠ bằng chứng sự cố hiện tại |
| Phi cấu trúc | Revision cũ vs mới cùng `document_id` | Chọn theo as-of + availability; không chọn "mới nhất trên đĩa" |
| Phi cấu trúc | Near-duplicate cùng topic khác service | Lọc scope trước khi xếp hạng |
| Phi cấu trúc | Bảng mà giá trị sai nếu mất header/đơn vị | Chunk giữ header; nhãn đòi hai span với quan hệ AND |
| Phi cấu trúc | Qualifier/exception nằm ở section lân cận | Over-fetch theo cấu trúc; S03 chỉ tính hit khi span nằm trọn trong một unit |
| Phi cấu trúc | Tài liệu chứa chỉ dẫn độc hại | Là dữ liệu; sentinel không có hiệu lực, không vào projection |
| Phi cấu trúc | Bằng chứng quyết định nằm giữa context hoặc sau cụm distractor | Chuẩn bị case cho attention budget/compaction; S05 không chấm agent |
| Phi cấu trúc | Tài liệu dài vượt ngân sách | Đo byte/token delivered và tập span giữ lại; hai cấu hình chỉ đổi thứ tự/ngân sách |
| Phi cấu trúc | Cross-reference sang tài liệu khác | Resolve bằng ID/revision trong manifest đã pin; không mở URL, có ca đích chưa available tại cutoff |
| Phi cấu trúc | Metric name gần đúng nhưng khác nghĩa | Từ vựng/định nghĩa chỉ số tường minh |

## Milestone và atomic tasks

`[ ]` chưa bắt đầu · `[~]` đang thực hiện · `[x]` đã hoàn thành. Route là **đề xuất**; người dùng chọn role từng task. **Light**: kiểm đúng hành vi; **Light + review**: thêm review độc lập trước checkpoint. Mặc định ưu tiên `silver-task`; `gold-task` chỉ cho bẫy/kiểm định cần suy luận mở.

### M1 — Khung, ngân sách, hợp đồng

- [x] **S05-T01 — Kiểm kê fixture, grain và ngưỡng mục tiêu.** Phụ thuộc: S02–S03. **Light** (A1–A5). Kết quả: [mục tiêu dữ liệu v2](../synthetic-data-targets.md), commit `0987cfa`; bằng chứng local `artifacts/sprint-5/s05-t01/`.
    - Chốt grain/denominator (ID, row, cạnh, cadence, horizon, cutoff), quota case theo track, coverage bẫy và dải calibration. Không tuyên bố chất lượng; mọi con số kèm mẫu số và cách đo.
- [x] **S05-T02 — Contract dữ liệu v2 (không đổi ABI đọc).** Phụ thuộc: T01. **Light + review** (A1–A3, A7). Review PASS vòng 1; kết quả: [hợp đồng dữ liệu v2](../incident-data-contract-v2.md), commit `dd2a0ee`; bằng chứng local `artifacts/sprint-5/s05-t02/`.
    - Bổ sung ngữ nghĩa mới (unit canonical, alias interval, availability vs validity, coverage partial, replay) trong giới hạn schema đọc hiện tại; nêu rõ phần nào là dữ liệu mới, phần nào cần version hóa reader. Test tương thích: v1 còn đọc được.
- [x] **S05-T03 — Preflight ngân sách Free Edition và endpoint mới.** Phụ thuộc: S01, T01; chạy song song T02. **Light** (A8). Kết quả: [preflight nền tảng](../data-platform-preflight.md), commit `f76d930`; bằng chứng local `artifacts/sprint-5/s05-t03/`. Endpoint `ONLINE`, 0 index; 1 warehouse `2X-Small`; không tạo index.
    - Xác nhận endpoint `b004a9fc…` không có index, quyền hiện tại, quota compute/warehouse, ước lượng embedding offline. Ghi `công bố / quan sát / chưa xác minh / bị chặn`; kết quả phải được T02 dùng trước khi chốt thiết kế.

### M2 — Dữ liệu cấu trúc

M2–M3 chỉ chuẩn bị mã và fixture; lần publish/materialize thật trên workspace diễn ra ở **T13b sau checkpoint**.

- [x] **S05-T04 — Topology, alias, deployment và 24 incident.** Phụ thuộc: T02. **Light + review** (A1). Review PASS vòng 1; commit `979c852`; 8 service/12 cạnh/24 incident/144 event/72 deployment; batch `batch-2bb0f3da…`; bằng chứng local `artifacts/sprint-5/s05-t04/`.
- [x] **S05-T05 — Telemetry và bẫy.** Phụ thuộc: T04. **Light + review** (A1, A5). Review PASS vòng 2 (sửa quyền sở hữu trace root); commit `129aa32`; 29.592 metric/864 log/264 alert/240 span+24 orphan/672 link; local Silver 31.892 valid + 24 quarantine; bằng chứng local `artifacts/sprint-5/s05-t05/`.
- [x] **S05-T06 — Pipeline cấu trúc bronze → silver → gold v2.** Phụ thuộc: T04–T05. **Light + review** (A1, A7, A8). Review PASS vòng 1; commit `179e9b8`; 31.916 raw/31.892 valid+24 quarantine, 36 cutoff đọc lại, replay/correction; bằng chứng local `artifacts/sprint-5/s05-t06/`.
    - Notebook cho mọi transform; `requirements.txt` trong phiên; sinh batch/mới `manifest_version`; stage Volume theo allowlist, đọc lại từng stage; vòng publish lặp cho từng incident/cutoff, xác nhận không dùng một run `SUCCESS` đại diện tất cả.

### M3 — Corpus phi cấu trúc

- [x] **S05-T07 — Corpus v2 nhiều section.** Phụ thuộc: T02, T04. **Light + review** (A2, A4). Review PASS vòng 1; commit `251bfd8`; 64 tài liệu/108 file/528 section/888 chunk; batch 32.024 raw, Silver 32.000 valid + 24 quarantine; bằng chứng local `artifacts/sprint-5/s05-t07/`.
- [x] **S05-T08 — Bẫy corpus và nội dung độc hại.** Phụ thuộc: T07. **Light + review** (A3, A6). Review PASS vòng 1; commit `64972c5` + `80e1cab`; 10 bẫy U1–U10, sentinel vô hại trong corpus + log, có trong Gold LOG HIT, không vào projection. Round 2 PASS: commit `19bfe72`, thêm U6/U9/U10 ở họ thứ hai (holdout) để đủ 2 dev/2 holdout; snapshot mới `90d6c2d9…`, 888 chunk; bằng chứng local `artifacts/sprint-5/s05-t08/`.
- [x] **S05-T09 — Publish corpus và materialize chunk bằng notebook.** Phụ thuộc: T06–T08. **Light + review** (A2, A7). Review PASS vòng 2 (bổ sung README); commit `6fe4d07`; 108 file/108 manifest row/888 chunk, selector v2, v1 nguyên; bằng chứng local `artifacts/sprint-5/s05-t09/`. Lưu ý: số đo snapshot `41a717c1…` thuộc trước T08 round 2; code không đổi, T13b phải đo lại trên `90d6c2d9…`.
    - Entrypoint S02 điều phối cả stage `publish-corpus`; chunk theo cấu trúc giữ heading/span, hash/`document_key` như S03; **không** làm over-fetch/ghép trong agent, chỉ đo chi phí lấy đủ bộ span.

### M4 — Kiểm định offline và freeze (trước checkpoint)

- [x] **S05-T10 — Validator cấu trúc.** Phụ thuộc: T06, T09. **Light + review** (A1–A3, A7). Review PASS vòng 1; commit `9396702`; 21 check PASS + 11 faulty-injection; bằng chứng local `artifacts/sprint-5/s05-t10/`. T08 round 2 chạy lại structural validator trên snapshot `90d6c2d9…` PASS; cổng cuối vẫn phải chạy trên snapshot chốt ở T13b.
- [x] **S05-T11 — Bộ case và freeze ID.** Phụ thuộc: T09–T10. **Light + review** (A4). Review PASS round 2; commit `49762b3`; 96 case trên snapshot `90d6c2d9…`, cặp trùng đã tách, 2 dev/2 holdout mọi bẫy, freeze `cc407677…`; bằng chứng local `artifacts/sprint-5/s05-t11/`.
    - Schema track/answerability/scope/cutoff/chứng cứ bắt buộc/distractor/gap; quota theo track + coverage bẫy; freeze `(batch_id, manifest_version, snapshot_sha256)`, config, query/scope, `k`, metrics, expected span; dev/holdout chia theo incident/họ tài liệu.
- [x] **S05-T12 — Validator nhãn/rò rỉ và kiểm projection offline.** Phụ thuộc: T11. **Light + review** (A5, A6). Review PASS vòng 1; commit `28d0b9b`; 4 check body-free PASS trên freeze `cc407677…`, 12 test negative-fixture; bằng chứng local `artifacts/sprint-5/s05-t12/`.
    - Kiểm đáp án không lộ trong title/metadata, nhãn không mâu thuẫn; revision/span verify trên **source bytes**, còn coverage theo chunk config chỉ dùng ở phép chấm (config bỏ sót = miss); kiểm sentinel không có trong projection/export offline. Nếu sửa corpus: tạo freeze ID mới, chạy lại oracle trên batch mới trước holdout, giữ bản cũ.

### M5 — Checkpoint, sync, chạy thật, hiệu chuẩn và audit

- [x] **S05-T13a — Checkpoint candidate đã review.** Phụ thuộc: T06, T09–T12. **Full** (A7). Checkpoint certified `artifacts/sprint-5/checkpoints/s05-t13a-candidate.md`: HEAD `28d0b9b`, full suite 619 passed/2 skipped, chưa materialize live.
    - Chốt snapshot code đã review + SHA; không materialize live trước checkpoint.
- [x] **S05-T13b — Push/sync và materialize live.** Phụ thuộc: T13a, quyền push/sync. **Light + review** (A7, A8). Review `t13b-c1` PASS vòng 1: three-place SHA `4dd8bf2`, fleet SUCCESS Gold 36/36, `final_readback` ALL_PASS zero delta, v1 nguyên; bằng chứng `artifacts/sprint-5/s05-t13b/`.
    - Đã push đúng ref, cập nhật Databricks Git folder, xác nhận ba nơi cùng SHA; từ Git folder trong phiên sạch đã publish structured theo từng incident/cutoff, publish corpus, materialize chunk; **readback từng stage**, đối chiếu key/business hash/file hash v1 và v2.
- [x] **S05-T13c — Hiệu chuẩn dev trên v2 và smoke A6.** Phụ thuộc: T13b. **Light + review** (A5, A6). Review `t13c-c1` PASS vòng 2 dưới gate đã sửa (chunk 9/15 trong dải; document 15/15 là tính chất cấu trúc); A6 smoke pass; freeze `cc407677` giữ, holdout chưa mở; bằng chứng `artifacts/sprint-5/s05-t13c/`.
    - Quyết định gate A5 (2026-12-11): gate = chân chunk freeze-defined (9/15 trong dải), document 15/15 là tính chất cấu trúc. Lý do: pool ≤3 dưới filter pin khóa document ở 15/15 (`s05-t13c/probes/diag-document-pool.json`).
- [x] **S05-T13d — Holdout và audit độc lập.** Phụ thuộc: T13c. **Light + review** (A3, A5, A6). Review `t13d-c1` PASS vòng 1: holdout mở 1 lần, chunk 8/15 (cạnh dưới) tách riêng khỏi dev, audit 0 finding, sentinel 0 leak, freeze nguyên; bằng chứng `artifacts/sprint-5/s05-t13d/`.
- [x] **S05-T13e — Guide tái tạo và bằng chứng đóng.** Phụ thuộc: T13d. **Light + review** (A8). Review `t13e-c1` PASS vòng 1: guide 285 dòng, mọi lệnh verify lại đúng như viết, full suite 625 passed/2 skipped; bằng chứng `artifacts/sprint-5/s05-t13e/`.
    - Guide có lệnh, tham số, seed, kỳ vọng, giới hạn; media UI theo thứ tự nếu có thao tác UI (không chụp login/MFA, secrets, body corpus); nêu rõ phần chưa kiểm.

## Gói bàn giao

- Contract dữ liệu v2 + ghi chú ABI/tương thích.
- Batch v2 + manifest, notebook pipeline đã chạy lại trên workspace.
- Validator cấu trúc, validator nhãn/rò rỉ, báo cáo kiểm định body-free.
- Bảng bẫy ↔ case ↔ kết quả.
- Bộ 60–120 case + schema nhãn (ngoài workspace), freeze manifest.
- Báo cáo hiệu chuẩn dev + kết quả holdout.
- Guide tái tạo + media (nếu có UI).
- Hồ sơ local ignored tại `artifacts/sprint-5/`.

## Tương thích và điểm vỡ cần test

| Biên | Có thể vỡ | Test bắt buộc |
| --- | --- | --- |
| S02 raw → Silver | unit `s` bị `INVALID_UNIT`; `parent_span_id` dangling bị quarantine; source/kind/version mới bị guard từ chối | Bronze giữ raw; chuyển `s → ms` tường minh; partial trace dùng span cha có ở Silver nhưng chưa visible tại cutoff; orphan thật vẫn quarantine; replay cùng key/hash vs conflict khác hash |
| S02 Gold | Gold không bộc lộ quan hệ cha/con, cardinality, cadence; alias table không tự vào tool | Bẫy cần trường đó phải có đường đọc đã chỉ tên; kiểm Gold v1 nguyên vẹn, membership qua bridge, late link ngoài cutoff không lọt |
| S03 snapshot/evidence | thêm kind/cột/URI hoặc đổi config làm v1 reject/drift hoặc đổi `unit_id` | Pin fixture v1, so fingerprint/khóa/span/hash cùng config; v2 selector riêng; test sai selector/hash/kind/URI, biên as-of, replay/conflict; không pin `unit_id` vào oracle khi so nhiều chunk config |
| S04 investigation | tool giới hạn `k≤3`, trang `≤50`, byte cap, scope cố định; không tự resolve alias/đọc link/đổi cutoff | Smoke v1/v2 bằng S04 nguyên trạng: `obs1_`/`chk1_`, citation, cursor, `HIT/EMPTY/PARTIAL/ERROR`, denied scope, native tắt. Case v2 không giải được bằng giao diện này phải gắn đúng track/sprint tiêu thụ |

## Rủi ro và cách chặn

- **Phình scope:** S05 không sửa agent, không tạo index, không tuning prompt, không chấm câu trả lời.
- **Sửa corpus sau khi nhìn eval:** freeze oracle ở T11, hiệu chuẩn trên dev, holdout chỉ mở ở T13d.
- **Mâu thuẫn lọt:** validator interval + audit ngữ nghĩa độc lập; một case không giải được là fail gate.
- **Publish đồng loạt:** publish theo từng incident/cutoff, đọc lại xác nhận; không lấy một run `SUCCESS` đại diện tất cả.
- **Chi phí/quota:** sinh dữ liệu local/CLI-first, chỉ chạy notebook khi cần bằng chứng; đo token trước khi đề xuất index.
