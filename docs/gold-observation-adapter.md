# Adapter quan sát Gold chỉ đọc

Tài liệu này giải thích cách agent đọc **một lát cắt Gold** để lấy quan sát có nguồn, có khóa và có thông tin khoảng trống, mà không để model sinh SQL hay tự mở rộng phạm vi. Đây là phần adapter dữ liệu của [hợp đồng điều tra](agent-investigation-contract.md): runtime vẫn sở hữu scope, policy, registry công cụ, ghép `call_id` và việc mint citation. Adapter chỉ trả dữ liệu; một envelope hợp lệ về cấu trúc **không** cấp quyền hay tạo citation.

## Trách nhiệm từng module

| Module | Làm gì | Không làm gì |
| --- | --- | --- |
| `src/incident_investigation/scope.py` | Dựng scope bất biến từ cấu hình runtime, kiểm UTC/cửa sổ/service, tính `scope_sha256` theo đúng trường của hợp đồng. | Nhận scope từ user, evidence hoặc model; tự đổi cutoff. |
| `src/incident_investigation/evidence.py` | Định nghĩa enum observation, bản ghi `TimelineObservation`, công thức `obs1_` và lineage S02. | Quyết định hàng nào đủ điều kiện; tạo citation. |
| `src/incident_investigation/envelope.py` | `HIT/EMPTY/PARTIAL/ERROR`, enum lý do, số đếm, hạn mức và hash chiếu `env1_`. | Chứa nhãn, root cause, prompt hay quyền. |
| `src/incident_investigation/gold_query.py` | Một template SQL cố định, cột cố định, tham số ràng buộc và cursor opaque gắn scope. | Nhận chuỗi SQL, tên bảng, LIMIT hay offset từ caller. |
| `src/incident_investigation/gold_source.py` | Protocol nguồn chỉ đọc; fixture in-memory và nguồn Spark của notebook. | Ghi bảng, đổi grant, tạo index, đọc link hay tài liệu. |
| `src/incident_investigation/spark_timestamp.py` | Chứng minh session/driver UTC-equivalent rồi mới gán nhãn UTC cho timestamp naive; value aware đổi theo instant. | Giả driver là UTC chỉ vì session đã đặt UTC; sửa policy UTC chung hay đọc bảng. |
| `src/incident_investigation/timeline_tool.py` | Validate args đóng, kiểm snapshot, áp bất biến as-of, đóng gói envelope. | Gọi model, quyết định policy hay mint citation. |

## Luồng một lần đọc

1. Runtime đóng băng `InvestigationScope` trước inference đầu tiên. Mọi đối số từ model đi qua `TimelineQueryArgs.from_mapping`: chỉ có `evidence_types`, `service_ids`, `page_size`, `cursor`; khóa lạ (kể cả `sql`) bị từ chối trước khi đọc.
2. Adapter kiểm snapshot: trạng thái `PUBLISHED`, fingerprint cấu trúc khớp giá trị runtime đã đóng băng nếu có. `NOT_PUBLISHED` hoặc lệch fingerprint dừng trước truy vấn.
3. Nguồn thực hiện **một** truy vấn Gold có cột cố định, `WHERE incident_id = :incident_id`, `diagnostic_cutoff_utc = :cutoff`, lọc type/service đã xác thực, ORDER BY khóa và `LIMIT` nhỏ. Mọi giá trị đều là tham số; CASE trong SQL chỉ gắn nhãn để đếm lý do loại.
4. Adapter lặp lại các điều kiện trên từng hàng trước khi tạo observation: incident/environment/cutoff đúng scope, service thuộc `service_scope`, availability không sau cutoff, `event_time_utc` nằm trong `[start, end)`, type nằm trong tập yêu cầu, khóa không trùng.
5. Kết quả là envelope có `evidence[]` kèm khóa Gold và lineage, `counts.by_evidence_type`, `counts.excluded`, `counts.gaps`, `limits`, `status`, `reason_codes` và `result_envelope_sha256`. Citation do runtime mint khi giao evidence, không phải do adapter tạo.

## Bất biến dễ nhầm

| Điều kiện | Hành vi đúng |
| --- | --- |
| `source_available_at_utc == cutoff` | **Được tính**; mốc sau cutoff bị loại và đếm là `not_yet_available`. |
| `event_time_utc == window_start_utc` | Được tính; `== window_end_utc` bị loại và đếm là `out_of_window`. |
| `ingested_at_utc` | Chỉ là lineage vận hành; nhận muộn sau cutoff không loại bỏ quan sát. |
| Service khác, incident khác, environment khác | Bị loại và đếm `out_of_scope`; trùng service/thời gian không đủ để gán vào case. |
| Không có hàng đủ điều kiện | `EMPTY` + `NO_OBSERVATIONS_IN_WINDOW` + `gaps`; **không** ghi giá trị `0`, không thêm dòng giả. |
| Snapshot chưa công bố / fingerprint lệch | `ERROR` + `SNAPSHOT_NOT_PUBLISHED` / `SNAPSHOT_DRIFT`; không đội lốt telemetry rỗng. |
| Lỗi quyền, timeout, lỗi đọc khác | `ERROR` + `READ_FAILED`/`TIMEOUT`, `error_class` là enum đóng; không chép message gốc (có thể chứa request/secret). |
| Còn trang sau (`next_cursor`) | Không tuyên bố gap có thẩm quyền cho trang hiện tại; cursor là token opaque gắn `scope_sha256`, không phải offset tự do. |

Args sai hoặc ngoài scope trả tool result lỗi mà **không** gọi nguồn: `ARGS_INVALID`, `SCOPE_DENIED`. Văn bản trong observation (kể cả chuỗi giả chỉ dẫn) chỉ là dữ liệu; nó không đổi scope, tool, kênh hay cutoff.

## Timestamp Spark và múi giờ chạy

PySpark `TimestampType.fromInternal` tạo `datetime.datetime` **naive theo giờ local của driver** bằng `datetime.fromtimestamp(...)`; `spark.sql.session.timeZone` điều khiển cách Spark diễn giải TIMESTAMP trong SQL nhưng không tự làm giá trị Python thành aware ([mã nguồn PySpark](https://spark.apache.org/docs/latest/api/python/_modules/pyspark/sql/types.html), [TIMESTAMP Databricks](https://docs.databricks.com/aws/en/sql/language-manual/data-types/timestamp-type), [TIMEZONE](https://docs.databricks.com/aws/en/sql/language-manual/parameters/timezone)). Notebook đặt session `UTC`, nhưng điều đó không chứng minh driver cũng UTC.

`SparkTimelineSource` chỉ gán `tzinfo=UTC` cho giá trị naive sau khi đã kiểm:

- session `spark.sql.session.timeZone` tương đương UTC (hoặc vùng có offset 0 tại các mốc thử);
- driver có giờ local khớp UTC tại các mốc thử rải trong năm.

Giá trị aware được đổi theo instant bằng `astimezone(UTC)`; mọi giá trị không phải timestamp giữ nguyên. Nếu một trong hai điều kiện trên không chứng minh được, nguồn ném lỗi và adapter trả `ERROR`/`READ_FAILED` với `error_class=TIMEZONE_UNVERIFIED`, **không** đọc thêm hàng và không gán nhãn UTC tùy tiện. `format_utc` vẫn từ chối naive ở mọi biên khác.

Cùng một instant thì `event_time_utc`, `source_available_at_utc`, cutoff, `obs1_`, `sn1_` và `env1_` không đổi dù Spark trả naive, aware `+00:00` hay aware `+02:00`; lineage `ingested_at_utc` vẫn chỉ để truy nguồn.

## Tự chạy và kiểm lại

Từ gốc repo:

```powershell
uv run pytest tests/test_incident_scope.py tests/test_gold_observation_adapter.py -q
```

Bộ test dùng fixture synthetic inline, không đọc `data/`, không gọi Databricks, model hay mạng. Các nhóm kiểm:

- Khớp hash công bố: scope `sc1_…` ở hai cutoff, observation `obs1_…` và ba envelope `env1_…` của vệt điều tra mẫu, ca thiếu telemetry và ca cutoff muộn. Đây là đối chiếu độc lập với ví dụ trong hợp đồng, không phải tự so với chính giá trị do code vừa sinh.
- Biên thời gian: availability bằng cutoff / sau cutoff, `[start, end)`, `ingested_at_utc` muộn.
- Phạm vi: incident, environment, service khác bị loại ngay cả khi nguồn trả hàng sai; service ngoài `service_scope` bị từ chối trước I/O.
- Trạng thái: telemetry rỗng là gap, snapshot chưa công bố/drift là lỗi, lỗi quyền và timeout được lọc message, args/cursor sai không gọi nguồn.
- SQL và phân trang: chỉ cột cố định, mọi giá trị nằm ở tham số, LIMIT có giới hạn, cursor không dùng lại được ở scope khác.
- Timestamp Spark: fixture naive/aware `+02:00` cùng instant cho cùng snapshot/key; session hoặc driver không chứng minh UTC thì `READ_FAILED`/`TIMEZONE_UNVERIFIED`, không có SQL hay evidence; giá trị không phải timestamp giữ nguyên.

Để tự thử với fixture của riêng bạn, dùng cấu trúc hàng đúng 22 cột Gold trong `tests/test_gold_observation_adapter.py` và khởi tạo:

```python
from incident_investigation import (
    FixtureTimelineSource,
    InvestigationScope,
    TimelineObservationAdapter,
)

scope = InvestigationScope.from_mapping(scope_mapping)  # từ cấu hình runtime đã duyệt
adapter = TimelineObservationAdapter(FixtureTimelineSource(rows))
envelope = adapter.read_from_mapping(
    scope=scope,
    args_mapping={"evidence_types": ["ALERT_EVENT"], "page_size": 50},
    call_id="call-local-01",
)
print(envelope.status.value, envelope.counts.to_mapping(), envelope.result_envelope_sha256)
```

`rows` và `scope_mapping` ở đây là fixture synthetic; không copy case document thật hay ground truth vào code. Trên notebook Databricks, thay fixture bằng `SparkTimelineSource(session)` để chạy cùng template SQL với phiên Spark được phép đọc Gold; việc chạy thật, so với snapshot live và chứng minh quyền identity thuộc các bước runtime riêng.

## Giới hạn hiện tại

- Chưa đọc Gold live từ notebook và chưa đối chiếu fixture với snapshot workspace; mọi bằng chứng ở đây là local, deterministic.
- Chưa đo lại session và driver thật của notebook sau sửa này; kiểm local dùng session/driver giả không thay thế probe runtime của T14.
- Chưa có vòng tool calling, model, secret, egress, streaming hay trace sink; adapter không mint citation và không kiểm policy runtime.
- Nhánh retrieval native và hai guard as-of của nó nằm ngoài module này; mặc định tắt theo hợp đồng.
- Nguồn Spark dùng fingerprint từ khóa và hash integrity của đúng lát cắt incident/cutoff, có trần số hàng; vượt trần là lỗi, không "best effort".

## Tài liệu liên quan

- [Hợp đồng điều tra](agent-investigation-contract.md) — scope, schema tool/result, khóa/citation và ngữ nghĩa thiếu/lỗi.
- [Hợp đồng dữ liệu sự cố giả lập](synthetic-incident-data-contract.md) — cột Gold, lineage, cutoff và telemetry gap.
- [Hướng dẫn readme](../README.md) — vị trí module trong repo và các bước dữ liệu trước đó.
