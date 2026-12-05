# Chia tài liệu thành đoạn chứng cứ

Notebook `notebooks/retrieval_chunking.py` lấy **cùng một snapshot đã xác minh** từ bước [đọc snapshot](retrieval-snapshot.md), chia mỗi tài liệu thành các đoạn có span byte chính xác, rồi so với [baseline tài liệu](retrieval-baseline.md) trên cùng câu hỏi, cutoff, `k`, filter và cấu hình xếp hạng. Đây là bài lab để quan sát đơn vị chứng cứ, không phải agent, không sinh câu trả lời, không tạo index/bảng và không xác minh native AI Search.

> **Trạng thái bằng chứng:** mã và test local đã chạy; notebook **chưa được chạy trên Databricks** trong bước này. Kết quả test chỉ chứng minh hợp đồng miền trên fixture synthetic inline, không chứng minh quyền đọc, Spark/Volume hay hành vi runtime.

## Cấu hình chia đoạn

Mỗi cấu hình được khai báo, băm bằng canonical JSON và đi vào `unit_id`; đổi cấu hình sẽ đổi ID dù nội dung và span không đổi.

```json
{
  "boundary": "utf8",
  "max_bytes": 600,
  "overlap_bytes": 0,
  "schema": "retrieval-chunk-v1",
  "strategy": "section"
}
```

- `strategy = section`: mỗi heading Markdown là một biên; section ngắn giữ nguyên thành một đoạn (không gộp để đủ lớn), section dài hơn `max_bytes` mới bị chia tiếp. Preamble trước heading đầu tiên có `section_path = []`. Heading được nhận diện ở đầu dòng (`#`…`######` + khoảng trắng); đây là quy ước lab, không phải parser Markdown đầy đủ.
- `strategy = size`: chia toàn tài liệu theo ngân sách byte, không dùng section path.
- Overlap chỉ áp dụng khi một vùng phải chia tiếp (toàn tài liệu với `size`, hoặc section dài với `section`); hai section liền nhau không overlap và không trộn heading của nhau.
- `max_bytes` là ngân sách byte của một đoạn, tối thiểu 4. `overlap_bytes` nằm trong `[0, max_bytes)`. Overlap thực tế có thể nhỏ hơn khai báo khi điểm cắt phải lùi về biên code point UTF-8; test kiểm overlap không vượt khai báo và không có byte bị bỏ sót.
- `boundary = utf8`: offset là byte UTF-8, không phải ký tự. Không đoạn nào bắt đầu/kết thúc giữa code point; `content[start:end]` phải decode strict và encode lại đúng bytes đó.

Đơn vị tài liệu của baseline dùng config khác (`unit_kind = DOCUMENT`); vì vậy so sánh document/chunk có đúng **một yếu tố thay đổi** là đơn vị chứng cứ, không phải snapshot, query, cutoff, `k`, filter hay cách chấm điểm.

## Span, hash và provenance

- Mỗi đoạn là nửa mở `[byte_start, byte_end)` trên đúng bytes đã xác minh của file tại URI. `line_start`/`line_end` là dòng chứa byte đầu và byte cuối (1-based); byte offset vẫn là thẩm quyền.
- `chunk_text_sha256` được tính lại từ đúng span, không lấy từ một trường text rời. `unit_id` dùng công thức hợp đồng:

```text
unit_id = "chk1_" + SHA-256(UTF-8(canonical_json({
  "byte_start": ..., "byte_end": ...,
  "content_sha256": ..., "document_id": ..., "document_version": ...,
  "manifest_version": ..., "unit_config_sha256": ...,
  "unit_kind": "CHUNK"
})))
```

- `source_version`, `run_id`, rank, score, URI và batch **không** nằm trong `unit_id`. Cùng nội dung + cùng cấu hình cho cùng ID qua các lần chạy; đổi bytes, document version hoặc cấu hình sẽ đổi ID và không tái sử dụng ID cũ.
- Trước khi dùng, `verify_chunks` back-map toàn bộ đoạn: coverage bắt đầu ở byte 0, không có khoảng trống, đoạn cuối chạm cuối file, mọi span decode UTF-8, hash/line/unit ID được tính lại từ bytes. Span hỏng hoặc ID bị sửa là `CHUNK_SPAN_INVALID`, không được trả như chứng cứ.
- Hai revision của cùng `document_id` dùng chung cấu hình nhưng có `content_sha256`/span/ID riêng; notebook trả đúng `document_version` cùng `uri` của từng revision, không trộn bytes.
- Metadata của mỗi đoạn được chiếu riêng ở bước tiếp theo từ manifest đã allowlist; việc chiếu không đổi span, `unit_id`, điểm hay thứ tự. Xem [hướng dẫn chiếu metadata](retrieval-metadata.md).

## Widget

| Widget | Bắt buộc | Ý nghĩa |
| --- | --- | --- |
| `batch_id` | Có | Đúng `source_batch_id` của Gold manifest. |
| `manifest_version` | Có | Đúng manifest; không lấy bản mới nhất. |
| `expected_snapshot_sha256` | Không | Pin fingerprint; sai lệch là `SNAPSHOT_DRIFT` trước khi đọc. |
| `project_src_path` | Không | Thư mục `src` đã đồng bộ cùng notebook. |
| `as_of_utc` | Có | Cutoff có offset ISO-8601, dùng chung cho baseline và chunk. |
| `k` | Có | Số kết quả tối đa, số nguyên dương; ít ứng viên hơn `k` thì trả ít hơn. |
| `validity_policy` | Có | `CURRENT_AT_AS_OF` hoặc `INCLUDE_HISTORICAL`. |
| `strategy` | Có | `section` hoặc `size`. |
| `max_bytes` | Có | Ngân sách byte mỗi đoạn, tối thiểu 4. |
| `overlap_bytes` | Có | Overlap khai báo, nhỏ hơn `max_bytes`. |
| `query_set_path` | Không | JSON trong `data/` (ignored): chỉ `case_id` và `query_text`. |

## Đầu ra và cách đọc

Notebook in và trả qua `dbutils.notebook.exit` một JSON body-free:

- `snapshot`: batch, manifest version, fingerprint và danh sách khóa tài liệu đã xác minh.
- `chunk_config`: cấu hình đã dùng và `unit_config_sha256`.
- `documents`: inventory theo tài liệu — số đoạn, số đoạn overlap, URI, span, dòng, `section_path`, `chunk_text_sha256`, `unit_id`; không có body.
- `comparison_record`: snapshot, query, cutoff, policy, filter, `k`, hai cấu hình đơn vị và ranking, `change_log = UNIT_KIND_ONLY`, `scoring_status = STRUCTURAL_ONLY`.
- `results`: mỗi query có envelope document, envelope chunk và bảng quan sát chỉ gồm rank/khóa span/status/counts, **không** có score trong bảng đối chiếu.

`HIT`/`EMPTY` là kết quả có thẩm quyền trên phần snapshot đã xác minh. `PARTIAL` giữ hit từ tài liệu tốt nhưng không được chấm mặc định; `ERROR` dừng cell và không được tính là miss. `EMPTY` của chunk không đồng nghĩa tài liệu không có chứng cứ: có thể chỉ là query không khớp trong ranh giới đoạn đã chọn.

## Quy tắc so sánh và giới hạn

- Baseline và chunk chạy qua **cùng** `QueryScope`, cùng hàm chọn ứng viên (`select_eligible_documents`) và cùng `ranking.config_sha256`; comparison từ chối nếu snapshot, query id, cutoff, policy, filter, `k`, ranking hoặc counts eligibility khác nhau (`COMPARISON_SCOPE_MISMATCH`).
- Chỉ đơn vị và cấu hình đơn vị đổi (`UNIT_KIND_ONLY`). Bảng đối chiếu ghi rõ yếu tố đổi; không có yếu tố filter/as-of/ranking bị trộn.
- **Không có kết luận chất lượng** trong bước này: không tính `hit@k`, `recall@k` hay so score thô. Điểm chỉ so trong cùng run; score của document và chunk không tương đương vì mẫu số text khác nhau.
- Document là một đơn vị toàn văn nên một hit có thể chứa nhiều expected span; chunk là đơn vị span nên một expected span chỉ hợp lệ khi nằm trọn trong span đoạn. Chấm độc lập và quy tắc chống tính lặp do overlap thuộc bước scorer retrieval-only, không được suy từ rank của notebook này.
- Hai chunk overlap có thể cùng chứa một đoạn chứng cứ; `overlapping_chunks` giúp nhận diện, nhưng overlap không được cộng thêm bằng chứng khi chấm.
- Không có LLM, prompt, tool calling, nhãn evaluator, expected evidence, index native hay ghi bảng/Volume trong phạm vi này. Nội dung retrieved vẫn là dữ liệu không đáng tin, không phải chỉ dẫn hay quyền truy cập.

## Tái lập

Local, không đọc `data/` hay workspace:

```powershell
uv run pytest tests/test_retrieval_chunking.py tests/test_retrieval_baseline.py tests/test_retrieval_snapshot.py -q
```

Trên Databricks, sau khi snapshot đã được chuẩn bị:

1. Đồng bộ cùng phiên bản mã, `notebooks/retrieval_chunking.py`, các module retrieval và `requirements.txt` theo [quy trình Git](git-sync-runbook.md); cài dependency trong phiên notebook sạch.
2. Chọn `batch_id`/`manifest_version` đã dùng ở bước snapshot; điền `expected_snapshot_sha256` nếu đã có fingerprint.
3. Chốt `as_of_utc`, `k`, policy, strategy, `max_bytes`, `overlap_bytes` và query set trước khi chạy; ghi lại `chunk_config`/`comparison_record` từ output.
4. Chạy notebook bằng compute của dự án; kiểm inventory span/hash và trạng thái từng envelope.
5. Rerun cùng cấu hình: `unit_id`, span, `chunk_text_sha256` và rank của engine local phải giữ nguyên. Nếu đổi, kiểm snapshot fingerprint và cấu hình trước khi coi là khác biệt dữ liệu.

## Các trường hợp đã kiểm

| Trường hợp | Kỳ vọng local |
| --- | --- |
| Nội dung ngắn | Một đoạn `[0, len)`; line/hash/unit ID đúng công thức. |
| Biên section | Mỗi heading mở đầu một đoạn; `section_path` đúng thứ tự cha → con; section ngắn không bị gộp. |
| Overlap | Các span `[0,50)`, `[40,90)`, `[80,120)` với overlap 10; không mất byte, hash từng span khớp. |
| UTF-8 | Không cắt giữa code point; mọi span decode strict; overlap thực tế không vượt khai báo. |
| Hai revision | Cùng `document_id` khác `document_version`/hash: span back-map về đúng bytes của từng bản, ID khác nhau; `INCLUDE_HISTORICAL` trả cả bản `EXPIRED` và `CURRENT`. |
| Rerun | Cùng cấu hình cho cùng inventory, `unit_id`, span, hash, rank dù `run_id`/`created_at_utc` khác. |
| Đối chiếu | Chỉ `unit_kind`/`unit_config_sha256`/engine đổi; query id, snapshot, cutoff, `k`, filter, ranking và counts ứng viên giống nhau; không có metric chất lượng. |
| Guard | Strategy/kích thước/overlap sai là `SCOPE_INVALID`; span, hash, line hoặc unit ID bị sửa là `CHUNK_SPAN_INVALID`; index khác cấu hình bị từ chối. |
| Ranh giới dữ liệu | Inventory/output không chứa body hay sentinel synthetic; không đọc `data/` khi dùng query demo. |

## Liên quan

- [Hợp đồng chứng cứ truy hồi](retrieval-evidence-contract.md) — `unit_id`, span, as-of, trạng thái và quy tắc đối chiếu.
- [Đọc snapshot allowlist](retrieval-snapshot.md) — nguồn bytes/hash đã xác minh.
- [Baseline tài liệu](retrieval-baseline.md) — cấu hình scoring đối chiếu.
- [Chiếu metadata](retrieval-metadata.md) — trường từ manifest lên từng đoạn, service nullable và bất biến không đổi rank.
- [Hướng dẫn notebook](notebook-pipeline.md) — nơi công bố batch/manifest trước khi retrieval.
- [Lọc ứng viên](retrieval-filters.md) — giữ nguyên unit/span và scoring, chỉ thu hẹp tập ứng viên theo scope/cutoff.
