# Baseline lexical retrieval ở mức tài liệu

Notebook `notebooks/retrieval_baseline.py` lấy **một snapshot đã xác minh** từ bộ đọc của [notebook đọc snapshot](retrieval-snapshot.md), rồi xếp hạng các tài liệu bằng một công thức lexical cố định. Đây là baseline để đo, **không** phải fallback của AI Search, không phải agent, không sinh đáp án và không xác minh native trên workspace.

> **Trạng thái bằng chứng:** mã và test local đã chạy; notebook **chưa được chạy trên Databricks** trong bước này. Mọi kết quả dưới đây là hành vi đồng nhất của module trên fixture synthetic inline, không phải số liệu retrieval từ corpus thật hay bằng chứng runtime.

## Công thức đã khóa

- Token: `casefold()` rồi tách bằng regex ASCII `[a-z0-9]+`; giữ token có ít nhất 3 ký tự; mỗi query token chỉ đếm một lần.
- Điểm: `score = số query token distinct có mặt trong tập token của body tài liệu`. Không IDF, không stemming, không synonym, không phrase/proximity, không ngưỡng ẩn và không cộng điểm từ metadata.
- Ứng viên: chỉ tài liệu trong snapshot đã qua selector, allowlist, URI, hash và UTF-8 của bước đọc snapshot. Availability `source_available_at_utc <= as_of_utc` (bằng cutoff được tính); validity là nửa mở `[valid_from_utc, valid_to_utc)`; `INCLUDE_HISTORICAL` chỉ đưa bản `EXPIRED` vào với `revision_state = HISTORICAL`, không bao giờ đưa bản `NOT_YET_VALID`.
- Filter `service_id` (vắng mặt / `null` / chuỗi), `document_kinds` và `topic` chỉ quyết định ứng viên; filter không tăng điểm và không nới khi ít kết quả.
- Không có term chung nào thì trả `EMPTY` + `NO_MATCH`; không độn tới `k`, không hạ ngưỡng, không trả tài liệu "gần đúng".
- Sắp xếp: điểm giảm dần, sau đó `document_id`, `document_version`, `content_sha256`, `byte_start`, `unit_id` tăng dần. `k` là tham số widget, số nguyên dương; nếu ít ứng viên hơn `k` thì trả ít hơn.
- Đơn vị là `DOCUMENT`: span `[0, len(content_bytes))`, config `{"schema":"retrieval-unit-v1","unit_kind":"DOCUMENT"}` có `unit_config_sha256 = 85bb872da98b75a7cf22a6498873101c5c77329f02836bc059443d2ae003ff6e`. `unit_id` suy từ bytes + config, không từ `run_id`, rank hay score.

Cấu hình baseline được băm và trả trong mỗi envelope để đối chiếu lại:

| Trường | Giá trị |
| --- | --- |
| `engine.kind` / `engine.id` | `LOCAL_BASELINE` / `local-lexical-document-v1` |
| `engine.config_sha256` | `c7b08afa5c3466639ca22704ead2bc424aacd4af34f230452d37f4f7a6283faf` |
| `ranking.config_sha256` | `2a7617a85ff5529e21bb4c8c9be23ba7bfe3dec4384a5cc96ddf9956d9e27d8a` |
| `ranking.score_kind` | `LEXICAL` |
| score cutoff | `null` (không có ngưỡng toàn cục) |

Envelope mang `snapshot.batch_id`, `manifest_version`, `snapshot_sha256`, `query.query_id`, `query.text_sha256`, `as_of_utc`, `validity_policy`, `filters`, `k`, `unit_config`, `ranking`, `status`, `reason_codes`, `counts` và `hits`. Query text đầy đủ **không** nằm trong kết quả. Mỗi hit có `rank`, `score`, khóa document/version, URI, hash, span đầy đủ, `validity_state` và `revision_state`; không có nhãn kỳ vọng root cause hay quyền truy cập.

`query_id` chỉ phụ thuộc `(query_text, as_of_utc, validity_policy, filters, k)` theo hợp đồng, nên cùng câu hỏi ghép được qua baseline, chunking, filter và ranking; snapshot vẫn kiểm riêng bằng fingerprint. `HIT`/`EMPTY` là kết quả có thẩm quyền trên phần đã xác minh. `PARTIAL` giữ hit từ tài liệu tốt nhưng **không được chấm mặc định**; `ERROR` dừng cell, không được tính là miss.

## Widget

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Chọn đúng `source_batch_id` từ Gold manifest. |
| `manifest_version` | Có | Chọn đúng manifest; không lấy bản mới nhất. |
| `expected_snapshot_sha256` | Không | PIN fingerprint; sai lệch là `SNAPSHOT_DRIFT` và dừng trước khi đọc. |
| `project_src_path` | Không | Thư mục `src` đã đồng bộ cùng notebook. |
| `as_of_utc` | Có | Cutoff có offset ISO-8601, ví dụ `2030-04-15T14:20:00Z`. |
| `k` | Có | Mặc định `3`; phải là số nguyên dương. |
| `validity_policy` | Có | `CURRENT_AT_AS_OF` (mặc định) hoặc `INCLUDE_HISTORICAL`. |
| `query_set_path` | Có cho nghiệm thu | Đường dẫn tập query đã duyệt trên Databricks, không chứa nhãn. Demo inline mặc định chỉ để minh họa, không phải ca nghiệm thu. |

File query set là danh sách nhỏ (`1..20`) gồm **duy nhất** `case_id` và `query_text`:

```json
[
  {"case_id": "synthetic-literal", "query_text": "checkout latency"},
  {"case_id": "synthetic-no-match", "query_text": "shard quorum rebalance"},
  {"case_id": "synthetic-generic", "query_text": "runbook onboarding"}
]
```

Ví dụ này minh họa hợp đồng, không phải dữ liệu nghiệm thu. Tập query dùng để chạy thật phải ở bề mặt Databricks được duyệt, không chứa expected evidence; notebook từ Git folder đọc tập query trong đúng scope. Không nạp tập query từ `data/` hoặc đưa rubric vào corpus/index/output chia sẻ.

## Tái tạo

Local (không cần workspace, không đọc `data/`):

```powershell
uv sync --group dev
uv run pytest tests/test_retrieval_baseline.py tests/test_retrieval_snapshot.py -q
```

Trên Databricks, sau khi snapshot [đã được chuẩn bị](retrieval-snapshot.md):

1. Đồng bộ cùng phiên bản mã, `notebooks/retrieval_baseline.py`, module baseline và `requirements.txt` theo [quy trình Git](git-sync-runbook.md); cài dependency trong notebook environment sạch. Không chạy baseline bằng SQL Warehouse rồi gọi là notebook đã chạy.
2. Chọn `batch_id`/`manifest_version` đã dùng ở bước snapshot; điền fingerprint từ lần đó vào `expected_snapshot_sha256` nếu có.
3. Chốt `as_of_utc`, `k`, policy và (nếu dùng) query set local trước khi chạy; ghi lại serialize config từ output.
4. Chạy notebook bằng compute của dự án. Cell đầu in tóm tắt snapshot (không có body), cell cuối trả JSON gồm `snapshot`, danh sách `case_id` và một envelope cho mỗi query.
5. Kiểm `status`: `HIT` có hit kèm span/hash; `EMPTY` có `hits: []` và lý do; `PARTIAL` kèm `DOCUMENT_UNVERIFIED` không được chấm; `ERROR` dừng và không tính miss.
6. Rerun cùng widget/fingerprint: `query_id`, `unit_id`, span, điểm và rank phải giữ nguyên với engine local; nếu đổi, đó là drift/config sai, không phải cải thiện chất lượng.

## Ba trường hợp minh họa trong test

| Trường hợp | Query synthetic | Kết quả local quan sát được |
| --- | --- | --- |
| Literal match | `checkout latency` | `HIT`: tài liệu có cả hai term đứng hạng 1 với `score = 2`; tài liệu chỉ có `checkout` đứng hạng 2 với `score = 1`. |
| Không match | `shard quorum rebalance` | `EMPTY` + `NO_MATCH`, `hits = []`, không độn kết quả dù `k = 3`. |
| Trông có vẻ đúng nhưng thiếu chứng cứ cụ thể | `latency` | Chỉ tài liệu có `latency` trong body được trả; tài liệu cùng `service_id`, cùng `topic`, có cụm `checkout runbook` nhưng không có term đó bị loại. Điểm thấp/vắng mặt **không** chứng minh câu trả lời sai; nó chỉ nói baseline không tìm thấy đơn vị chứng cứ khớp. |

Test cũng kiểm biên cutoff (availability bằng cutoff được tính, `valid_to` nửa mở), tie-break khi điểm bằng nhau, `k` cắt kết quả, `PARTIAL` không lộ body/sentinel, và query set có field nhãn bị từ chối. Xem `tests/test_retrieval_baseline.py` để chạy lại từng ca.

## Giới hạn và ranh giới

- Retrieval là read-only trên snapshot S02; không glob Volume, không đọc `fixtures/`, không thay body từ Silver và không ghi index/bảng/file nguồn. T02/T03 xác minh lineage **được khai báo** trong manifest; chưa có join chứng minh tới row Silver/Bronze thật trong bước này.
- Metadata không "làm giàu" điểm; một tài liệu cùng service/topic vẫn có thể thiếu evidence. Ngược lại, một hit lexical không tự chứng minh đủ chứng cứ: S04 diễn giải, S11 chấm độc lập, không suy nhãn từ rank hay score.
- Token hóa chỉ dùng ASCII và độ dài tối thiểu 3; văn bản không có token ASCII sẽ không sinh match. Không có stopword, phrase search hay similarity ngữ nghĩa; đây là lựa chọn thiết kế để đo, không phải giới hạn của Databricks.
- Đơn vị `DOCUMENT` thô: một hit có thể chứa nhiều expected span; khi so với chunk ở bước sau phải dùng cùng chuẩn chứng cứ và quy tắc chống tính lặp do overlap, nếu không thì không được quy khác biệt cho riêng chunking.
- Không có LLM, system prompt, tool calling, orchestration, context preload, scorer private, native endpoint/index hay bảng Delta mới trong phạm vi này. Chưa có bằng chứng quota/embedding/query native; mọi tuyên bố native vẫn là gap mở của T01/T09/T12.
- Dữ liệu ở Databricks; ground truth và điểm từng case chỉ scorer được phép đọc. Không đưa dataset, secrets hay điểm riêng vào Git, agent hoặc export chia sẻ. Rà tracked tree trước khi đồng bộ; `.gitignore` không xóa history.

## Liên quan

- [Hợp đồng chứng cứ truy hồi](retrieval-evidence-contract.md) — khóa, span, as-of, `HIT`/`EMPTY`/`PARTIAL`/`ERROR`, tie-break và nguyên tắc đối chiếu.
- [Đọc snapshot allowlist](retrieval-snapshot.md) — bước cung cấp bytes đã xác minh cho baseline này.
- [Chia tài liệu thành đoạn](retrieval-chunking.md) — đơn vị chunk trên cùng snapshot, kèm quy tắc đối chiếu cùng scope và giới hạn không kết luận chất lượng.
- [Hướng dẫn notebook](notebook-pipeline.md) — nơi công bố batch/manifest và ranh giới không chạy retrieval trong pipeline ghi.
