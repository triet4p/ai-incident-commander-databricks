# Tool truy hồi chứng cứ as-of cho agent điều tra

Tài liệu này giải thích cách agent lấy **đoạn chứng cứ truy hồi** đã xác minh trước khi đưa vào context, kể cả context nạp trước. Đây là phần adapter dữ liệu của [hợp đồng điều tra](agent-investigation-contract.md), dùng lại [hợp đồng chứng cứ](retrieval-evidence-contract.md) và đường lọc/ranking của [S03](retrieval-reproduction.md). Runtime vẫn sở hữu scope, policy, registry công cụ, `call_id` và việc mint citation; adapter chỉ trả dữ liệu và từ chối những gì chưa verify.

## Trách nhiệm từng module

| Module | Làm gì | Không làm gì |
| --- | --- | --- |
| `src/incident_investigation/scope.py` | Giữ frozen scope: incident, service, cửa sổ, cutoff, batch, manifest, fingerprint, engine/unit/ranking config và `native_retrieval`. | Nhận scope từ user, evidence hay model. |
| `src/incident_investigation/retrieval_source.py` | Chọn đúng snapshot đã verify từ S03 và giữ bộ đọc đúng URI content-addressed. | Glob Volume, đổi file, đọc bảng/tài liệu thay thế. |
| `src/incident_investigation/retrieval_tool.py` | Validate args đóng, kiểm engine pin, gọi lọc trước ranking của S03, cô lập revision conflict, đóng gói `search_evidence`. | Sinh SQL, nới filter/`k`, lấy bản mới hơn cutoff, bật native. |
| `src/incident_investigation/retrieval_evidence.py` | Hit chỉ chứa khóa/span/hash/provenance, số đếm, hạn mức và hash chiếu `env1_`. | Chứa body, nhãn đánh giá, quyền hay chỉ dẫn hệ thống. |
| `src/incident_investigation/delivery.py` | Bản ghi giao hàng do runtime tạo, registry theo `scope_sha256` và công thức citation `cit1_`. | Tự mint citation khi chưa được runtime giao. |
| `src/incident_investigation/unit_reader.py` | Đọc lại đúng span đã giao, kiểm hash tài liệu và hash span, giữ citation cũ. | Tạo evidence key/citation mới, trả text khi hash lệch. |

## Luồng một lần truy hồi

1. Runtime đóng băng `InvestigationScope` trước inference đầu tiên. `native_retrieval` mặc định `false`; nếu scope bật native ở baseline này, adapter dừng với `ERROR`/`NATIVE_GUARD_FAILED` thay vì thử query best effort.
2. Model chỉ đề nghị đối số đóng: `query_text`, `document_kinds`, `service_id` (vắng = không lọc; `null` = chỉ tài liệu không gắn service), `topic`, `k`. Khóa lạ, mảng rỗng, `k` vượt trần, service ngoài `service_scope` bị từ chối **trước** mọi I/O. Văn bản truy vấn là dữ liệu, không phải chỉ dẫn.
3. Adapter kiểm pin engine: `LOCAL_CHUNK`, id/config của S03, `unit_config_sha256` và `ranking_config_sha256` phải khớp scope. Lệch là `SCOPE_DENIED`; không tự chọn cấu hình khác.
4. S03 đọc snapshot theo đúng `(batch_id, manifest_version)`, kiểm allowlist/kind/URI/trùng khóa/fingerprint và hash từng file. Adapter đối chiếu fingerprint scope một lần nữa; lệch là `SNAPSHOT_DRIFT`, không phải `EMPTY`.
5. Eligibility lấy nguyên từ `filter_candidates` của S03 theo thứ tự: availability `source_available_at_utc <= cutoff`, validity nửa mở `[valid_from, valid_to)`, rồi filter scope. Adapter chỉ **bổ sung** bước cô lập xung đột revision: nhiều `document_version` cùng `CURRENT` tại cutoff bị loại trước ranking và đếm là `conflict`.
6. Chỉ các đơn vị còn lại mới được xếp hạng và trả hit. Mọi hit được đối chiếu lại với khóa ứng viên, span, `content_sha256`, `chunk_text_sha256` và bytes thật trước khi vào envelope; hit nào lệch bị bỏ và đếm là `unverified`.
7. Runtime mint citation từ `env1_` + evidence key + scope rồi giao envelope. Khi model đọc tiếp một unit, runtime đăng ký `DeliveryRecord`; `read_evidence_unit` tra cứu theo scope, đọc lại đúng URI, kiểm hash và giữ nguyên citation cùng `source_call_id`.

## Bất biến dễ nhầm

| Điều kiện | Hành vi đúng |
| --- | --- |
| Availability bằng cutoff / validity bắt đầu bằng cutoff | Được tính. Sau cutoff hoặc `valid_to == cutoff` bị loại và đếm. |
| `INCLUDE_HISTORICAL` | Revision hết hạn chỉ trả với `validity_state = EXPIRED`, `revision_state = HISTORICAL`; không tự trở thành bằng chứng nguyên nhân hiện tại. |
| Replay cùng bytes, khác `source_version` | S03 gộp thành một lineage đại diện; không nhân đôi evidence hay đổi `unit_id`. |
| Khác bytes cùng `document_version`, hoặc hai revision cùng `CURRENT` | `PARTIAL` + `REVISION_CONFLICT`; hit liên quan không bao giờ vào payload model. |
| Một tài liệu sai hash/UTF-8 | `PARTIAL` + `DOCUMENT_UNVERIFIED`; tài liệu đó không có hit, tài liệu đã verify vẫn trả. |
| Không có ứng viên / filter loại hết / không match | `EMPTY` với `NO_ELIGIBLE_DOCUMENTS` / `ALL_FILTERED_OUT` / `NO_MATCH`; ba mã này không gộp vào `ERROR`. |
| Snapshot drift, scope sai, guard engine lệch, native bật | `ERROR`, `hits = ()`, không có citation, không fallback sang bảng hay tài liệu khác. |
| Span đọc lại sai hash | `ERROR`/`HASH_MISMATCH`, `text = null`; không trả nội dung "gần đúng". |
| `max_bytes` nhỏ hơn span | Cắt tại biên code point UTF-8 và báo `truncated`; nếu không có biên phù hợp thì `BUDGET_EXHAUSTED`. |

Envelope `search_evidence` mang `hits`-body-free, `counts`, `limits`, `snapshot`, `query`, `unit_config`, `ranking_config_sha256`, `validity_policy`, `native_retrieval`, `status`, `reason_codes` và `result_envelope_sha256`. Không có trường nhãn, rubric, expected evidence, root cause hay quyền. Một `HIT` chỉ nói có đơn vị khớp trong scope, không nói đủ chứng cứ kết luận.

## Tự chạy và kiểm lại

Từ gốc repo:

```powershell
uv run pytest tests/test_retrieval_evidence_tool.py tests/test_incident_scope.py tests/test_gold_observation_adapter.py -q
```

Bộ test dùng fixture synthetic inline, không đọc `data/`, không gọi Databricks, model hay mạng. Các nhóm kiểm:

- Hash công bố của scope/fixture và projection `env1_`/citation `cit1_` tính lại độc lập bằng `canonical_json`.
- Biên availability/validity, replay cùng bytes, xung đột cùng version và chồng lấn revision, hash tài liệu sai.
- `EMPTY` ba lý do, `PARTIAL` với hit đã verify, `ERROR` drift/scope/native/args và chứng minh số lần đọc nguồn bằng 0 khi bị chặn.
- Truy một hit về đúng bytes: citation/source call giữ nguyên, hash khớp, đổi bytes là `HASH_MISMATCH`, unit chưa giao hoặc sai scope là `CITATION_UNKNOWN`.
- Sentinel vô hại trong body vẫn là dữ liệu; scope, `k`, allowlist không đổi và không có action nào được tạo.

Ví dụ tối giản với fixture tự viết (không dùng dữ liệu riêng):

```python
from incident_investigation import (
    FixtureRetrievalSource,
    InMemoryDeliveryRegistry,
    SearchEvidenceAdapter,
    UnitReader,
    citation_id_for,
    record_from_hit,
)

adapter = SearchEvidenceAdapter(FixtureRetrievalSource(manifest_rows, files))
envelope = adapter.search_from_mapping(
    scope=scope,                      # từ cấu hình runtime đã duyệt
    args_mapping={"query_text": "checkout latency", "k": 3},
    call_id="call-local-01",
)
hit = envelope.hits[0]
citation = citation_id_for(
    envelope_sha256=envelope.result_envelope_sha256,
    evidence_key=hit.evidence_key,
    evidence_kind="DOCUMENT_UNIT",
    scope_sha256=scope.scope_sha256,  # runtime mint, adapter không tự mint
)
registry = InMemoryDeliveryRegistry()
registry.register(
    record_from_hit(
        envelope=envelope, hit=hit, citation_id=citation, scope_sha256=scope.scope_sha256
    )
)
unit = UnitReader(FixtureRetrievalSource(manifest_rows, files), registry).read_from_mapping(
    scope=scope,
    args_mapping={"unit_id": hit.evidence_key},
    call_id="call-read-01",
)
print(envelope.status.value, unit.status.value, unit.chunk_text_sha256)
```

Trên notebook Databricks, thay fixture bằng `NotebookRetrievalSource` dùng chung `DatabricksSnapshotReader` của S03 với `dbutils.fs` dưới identity được phép. Việc chạy thật, đối chiếu native as-of, vòng tool calling, streaming và trace thuộc các bước runtime riêng; chưa được chứng minh ở đây.

## Giới hạn hiện tại

- Chỉ chạy local deterministic; chưa đọc Gold/Volume/index bằng notebook agent, chưa gọi model hay viết trace.
- Chỉ có đường `LOCAL_CHUNK` baseline. Native AI Search bị chặn mặc định; hai guard native và so payload trước/sau guard thuộc task riêng.
- Config hash trong ví dụ minh họa của hợp đồng điều tra là giá trị synthetic; runtime phải pin đúng hash do mã S03 đang dùng (`ChunkConfig`, ranking, engine). Lệch là `SCOPE_DENIED`, không tự sửa để khớp ví dụ.
- Registry trong ví dụ là in-memory cho một phiên điều tra; runtime quyết định nơi lưu và chu kỳ sống. Không có memory xuyên phiên.

## Tài liệu liên quan

- [Hợp đồng điều tra](agent-investigation-contract.md) — scope, tool/result, citation, trust và trace.
- [Hợp đồng chứng cứ](retrieval-evidence-contract.md) — snapshot, span, status, as-of và xung đột revision.
- [Hướng dẫn tái tạo retrieval](retrieval-reproduction.md) — nguồn S03 đã chạy và giới hạn native.
- [Hướng dẫn adapter Gold](gold-observation-adapter.md) — tool quan sát cấu trúc cùng chung scope/envelope.
