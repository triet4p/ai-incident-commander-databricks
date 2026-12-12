# Chấm retrieval-only bằng kỳ vọng riêng tư

> **Hồ sơ lịch sử — không chạy lại các lệnh bên dưới.** Có thể dùng lại thuật toán và rubric contract, không dùng export, bộ nhãn hoặc scorer chạy local để tạo verdict. Chấm trên Databricks compute với quyền scorer cách ly theo [luật hiện hành](../.agents/rules/execution-evidence.md).

Bộ scorer **local-only** (`retrieval_scoring.py`, `retrieval_expected.py`, `retrieval_export.py`) chấm kết quả truy hồi đã export. Nó không phải notebook Databricks, không được import hay chạy trong workspace, không đọc corpus/Volume và không tự sinh nhãn. Đầu vào chỉ gồm:

1. Một file kỳ vọng riêng tư dưới `data/` (ignored), do người chấm tự viết trước khi xem kết quả.
2. Một hoặc nhiều export body-free của cùng một cấu hình retrieval.

> **Trạng thái bằng chứng:** module và test local đã chạy trên fixture synthetic inline. Chưa có file kỳ vọng thật, chưa có export từ workspace và chưa có số liệu chất lượng nào trong bước này. Scorer không thay thế việc xác minh runtime, quyền đọc hay native AI Search.

## Vì sao cần ánh xạ riêng

Bộ evaluator hiện hành tham chiếu `source_record_id` ở grain sự kiện (deployment, metric, log, trace span, alert, incident event). Corpus retrieval là runbook/postmortem tổng hợp theo service/topic; nó không chứa các ID sự kiện đó và không có nhãn đoạn. Vì vậy:

- Không có ground truth chunk/span sẵn để so trực tiếp.
- Không được lấy hit hạng cao, score, hay “tài liệu trông đúng” làm nhãn.
- Kỳ vọng phải được **viết tay** ở grain tài liệu hoặc span, kèm lý do và các `source_record_id` evaluator làm căn cứ phạm vi case.
- `validate_evaluator_mapping` chỉ kiểm rằng các reference đó thật sự nằm trong `expected_timeline` của đúng case tham chiếu; nó không biến reference sự kiện thành nhãn đoạn.

## Quy trình ánh xạ và chấm

1. **Chốt snapshot và scope.** Chọn `batch_id`, `manifest_version`, `snapshot_sha256`, câu hỏi, cutoff, `validity_policy`, filter và `k`. Các giá trị này phải khớp export; scorer từ chối nếu lệch.
2. **Viết kỳ vọng trước khi xem kết quả.** Với mỗi case, khai báo `answerability`:
   - `EVIDENCE`: có ít nhất một expected unit.
   - `NO_ANSWER`: không có expected unit; dùng cho câu không có chứng cứ kỳ vọng.
3. **Chọn grain có thật.** `DOCUMENT` nghĩa là cả revision tài liệu; `SPAN` phải có `byte_start < byte_end` trên đúng bytes đã xác minh. Không khai báo span nếu chưa kiểm trên snapshot; không suy ra span từ chunk trả về.
4. **Ghi căn cứ.** Mỗi expected unit cần `source_record_ids` (ID trong `expected_timeline` của case tham chiếu) và `mapping_basis` giải thích vì sao tài liệu/span là chứng cứ cho câu hỏi, không phải vì nó được xếp hạng cao.
5. **Kiểm mapping.** Chạy CLI với `--evaluator` để kiểm reference; parser từ chối field lạ, evidence trùng, span thiếu, basis quá ngắn, `NO_ANSWER` có evidence hoặc `EVIDENCE` rỗng. Nếu có snapshot local đã xác minh, gọi `validate_expected_against_snapshot(expected_set, snapshot)` để kiểm tài liệu/hash và span decode UTF-8 strict trên đúng bytes.
6. **Export allowlist.** Chỉ dùng `export_scoring_result()` để bỏ body, snippet, metadata tùy ý và giữ các trường cần chấm. Raw export và file kỳ vọng nằm dưới `data/`, không vào Git/workspace.
7. **Chấm theo từng cấu hình.** Một lần gọi chỉ chứa một engine/unit/ranking config. Muốn so baseline với chunk, chấm riêng rồi so sánh; không trộn cấu hình vào một báo cáo.
8. **Chỉ lưu summary an toàn.** Dùng `report.summary()` hoặc `report.render()`; chúng chỉ có counts/tỷ lệ, không có document/span hay nhãn.

## Schema file kỳ vọng (ví dụ synthetic, không phải nhãn thật)

```json
{
  "schema_version": "retrieval-scoring-v1",
  "expected_set_version": "private-expected-v1",
  "mapping_note": "Authored before scoring; no ranking-derived labels.",
  "cases": [
    {
      "case_id": "case-demo",
      "answerability": "EVIDENCE",
      "query_sha256": "bdc3f0440aa214d977bcf6c3d54a419695a6854896cfd2204f82e4932b9029f7",
      "as_of_utc": "2030-03-16T14:20:00Z",
      "validity_policy": "CURRENT_AT_AS_OF",
      "filters": {"document_kinds": ["RUNBOOK"]},
      "k": 3,
      "snapshot": {
        "batch_id": "batch_demo_01",
        "manifest_version": "retrieval-demo-v1",
        "snapshot_sha256": "bbe0454ae4669608e4fa08ad95e5604819a25de5f253f1ee7001196ff0a63851"
      },
      "expected_evidence": [
        {
          "document_id": "doc_demo_checkout",
          "document_version": 2,
          "manifest_version": "retrieval-demo-v1",
          "content_sha256": "73fa3040696a6ae03856d907198086403d4513c2ddaa8e95ed957971a91f9f63",
          "grain": "SPAN",
          "byte_start": 0,
          "byte_end": 85,
          "source_record_ids": ["metric-demo-checkout-latency"],
          "mapping_basis": "The runbook span names the request-latency comparison the case asks for; selected from the verified body, not from a rank."
        }
      ]
    }
  ]
}
```

`filters` dùng cùng quy ước với retrieval: vắng mặt = không lọc; `service_id: null` = chỉ tài liệu không gắn service; `document_kinds` là tập con của `RUNBOOK`/`POSTMORTEM`; `topic` là so khớp đúng.

## Cách chạy

```powershell
uv run python -m synthetic_incidents score-retrieval `
  --expected-set data/private/retrieval-expected-evidence.json `
  --evaluator data/private/evaluator-reference.json `
  --results data/private/retrieval-exports/chunk.json `
  --summary-out data/private/retrieval-summary.json
```

- `--results` nhận một envelope, một list envelope, hoặc `{"results": [...]}`; lặp lại được cho nhiều file của **cùng** cấu hình.
- `--evaluator` tùy chọn nhưng nên dùng trước khi chấm thật; không có nó, scorer vẫn kiểm schema và reference nội bộ nhưng không đối chiếu evaluator.
- `--summary-out` chỉ ghi summary an toàn. Không trỏ output vào Git-tracked path.
- Lệnh in counts/tỷ lệ và câu “No labels or expected evidence IDs were printed.”

Để tạo export từ envelope retrieval đã có (không chạy trong workspace):

```python
import json
from pathlib import Path

from synthetic_incidents.retrieval_export import export_scoring_result

raw = json.loads(Path("data/private/raw-envelope.json").read_text(encoding="utf-8"))
Path("data/private/retrieval-exports/chunk.json").write_text(
    json.dumps(export_scoring_result(raw), ensure_ascii=False, indent=2),
    encoding="utf-8",
)
```

## Cách chấm

Quy tắc khớp là `span-containment-v1`:

- Cùng `manifest_version`, `document_id`, `document_version`, `content_sha256`.
- Nếu expected là span: `expected.byte_start >= hit.byte_start` và `expected.byte_end <= hit.byte_end`.
- Chunk chỉ chồng một phần expected span là `partial_overlap_count`, không phải hit.
- Cùng document nhưng khác version/hash là `wrong_revision_count`, không phải hit.
- Mỗi expected unit chỉ tính một lần dù nhiều chunk overlap cùng chứa nó; hit thừa được báo là `duplicate_overlap_hits`.
- `HIT`/`EMPTY` là scorable; `PARTIAL`/`ERROR` không vào mẫu số. Một hit vi phạm filter/as-of, stale, hoặc revision conflict làm case `SCOPE_LEAK`/`REVISION_CONFLICT` và bị loại khỏi chất lượng thay vì tính là miss.
- Case `NO_ANSWER` dùng `empty_correct`/`false_positive_count`, không vào mẫu số recall.
- Nếu mẫu số bằng 0, metric là `null`/`n/a`, không bị ép thành 0.

Metric và mẫu số:

| Metric | Mẫu số |
| --- | --- |
| `hit@k` | Số case `EVIDENCE` scorable; 1 nếu có ít nhất một expected unit khớp trong top `k`. |
| `recall@k` | Tổng expected unit của các case `EVIDENCE` scorable; mỗi unit tối đa một lần. |
| `mrr` | Số case `EVIDENCE` scorable; dùng `first_valid_rank`. |
| `empty_correct_rate` | Số case `NO_ANSWER` scorable; không trộn với recall. |
| `duplicate_overlap_hits`, `wrong_revision_count`, `partial_overlap_count`, `out_of_scope_count`, `stale_count`, `revision_conflict_count` | Diagnostics; báo riêng, không cộng vào recall. |

## Ranh giới và giới hạn

- CLI không tự đọc Volume; nó chỉ kiểm cấu trúc, reference evaluator, scope và khớp với hit export. Dùng `validate_expected_against_snapshot()` với snapshot đã xác minh khi cần kiểm bytes/hash/span trước khi chấm.
- Scorer không chứng minh một nhãn là đúng về mặt chuyên môn; nó chỉ ngăn nhãn được sinh tự động từ ranking và ngăn nhãn đi vào output chia sẻ.
- `PARTIAL`/`ERROR` không phải miss; `EMPTY` hợp lệ không che lỗi. Nếu export mâu thuẫn status/hits, scorer từ chối thay vì đoán.
- Không có native AI Search, index, embedding hay runtime nào được xác minh ở bước này.
- Không chấm root cause/đáp án agent; đây là scorer retrieval-only.

## Kiểm thử tái lập

```powershell
uv run pytest tests/test_retrieval_scoring.py -q
```

Fixture inline kiểm: expected span bị hai chunk overlap, miss, sai revision, case không có đáp án đúng/sai, `PARTIAL`/`ERROR` để mẫu số rỗng là `null`, allowlist export bỏ snippet/metadata/sentinel, scope lệch bị từ chối, mapping thiếu căn cứ/reference bị từ chối, span/hash đối chiếu snapshot đã xác minh, CLI không in nhãn và summary không chứa evidence.

## Bộ case đóng băng fleet-v2 làm nguồn kỳ vọng đã kịp đăng ký

Với corpus v2, bộ kỳ vọng phải tồn tại trước mọi lượt chạy: bộ 96 case đóng băng (schema, quota và freeze) được dựng từ batch đã sinh mà không xem kết quả baseline nào, rồi mới dùng làm căn cứ cho các lượt hiệu chuẩn sau. Chi tiết quota, chia dev/holdout theo incident/họ tài liệu, mẫu số hit@3 = 15, độ phủ 2/2 theo bẫy×phía và cách tái sinh cục bộ nằm ở [dữ liệu đánh giá cục bộ](evaluation-data.md#Bộ-case-đóng-băng-fleet-v2-96-case). Bộ đóng băng này không thay đổi hợp đồng chấm ở trên: scorer vẫn chỉ nhận export body-free và kỳ vọng riêng tư đã khớp khóa/span với snapshot đã pin trong freeze.

## Liên quan

- [Hợp đồng chứng cứ truy hồi](retrieval-evidence-contract.md) — khóa, span, trạng thái và metric gốc.
- [Đọc snapshot allowlist](retrieval-snapshot.md) — nguồn bytes/hash để kiểm span trước khi viết mapping.
- [Dữ liệu đánh giá cục bộ](evaluation-data.md) — ranh giới `data/` ignored và rubric riêng tư.
- [Tách thay đổi ranking](retrieval-ranking.md) — so sánh riêng từng cấu hình trước khi chấm.
