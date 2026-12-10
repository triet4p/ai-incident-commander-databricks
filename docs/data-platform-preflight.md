# Preflight nền tảng dữ liệu cho Sprint 5

Tài liệu preflight này chốt điều kiện nền tảng mà S05-T02 phải tôn trọng trước khi chốt hợp đồng dữ liệu v2. Mọi kiểm tra trên workspace đều chỉ đọc; không tạo index, sync, endpoint hay bảng, không gọi endpoint mô hình/embedding. Bằng chứng đã lọc nằm tại `artifacts/sprint-5/s05-t03/` (thư mục bị ignore) và tái lập bằng `probe.py` ở đó; tài liệu liên quan là [mục tiêu dữ liệu v2](synthetic-data-targets.md) mục 3.7–3.8 và [kế hoạch Sprint 5](sprint-plans/sprint-5.md) mục "Bất biến thiết kế".

Quy ước nhãn dùng xuyên suốt tài liệu:

- `công bố`: giới hạn do Databricks công bố trong tài liệu chính thức, kèm URL.
- `quan sát`: kết quả lệnh đọc trên máy/workspace này, kèm lệnh và tệp bằng chứng.
- `chưa xác minh`: chưa có phép đọc nào xác nhận được trong preflight này.
- `bị chặn`: phép kiểm không thực hiện được vì thiếu quyền/auth; mục này không có trường hợp nào sau các lệnh đã chạy, và phần bị chặn được nêu riêng ở mục 5 nếu phát sinh.

## 1. Bảng quyết định cho T02

| Hạng mục | Trạng thái | Nhãn | Điều kiện cứng cho T02 |
| --- | --- | --- | --- |
| Auth trên máy này | Profile mặc định hợp lệ, identity đang hoạt động qua cả đường profile đã loại biến môi trường | quan sát | Tài liệu thao tác phải nêu tường minh profile mà lệnh dùng; không ghi token/host/định danh cá nhân vào tài liệu hay notebook |
| Endpoint `ai-incident-endpoints` (`b004a9fc-51ff-4cfd-a6fa-e3b3b3f56812`) | Tồn tại, `ONLINE`, loại `STANDARD`, `num_indexes = 0`, danh sách index rỗng | quan sát | S05 vẫn không tạo index/sync trên endpoint này; endpoint chỉ được ghi nhận là sẵn sàng về mặt tồn tại và quyền |
| Quyền trên endpoint | Identity hiện tại có mục user trực tiếp `CAN_MANAGE` không kế thừa; nhóm `admins` có `CAN_MANAGE` kế thừa | quan sát | T02 không cần xin quyền thêm cho endpoint; mọi thay đổi quyền vẫn ngoài phạm vi S05 |
| Trần Free Edition | Một AI Search endpoint tối đa một search unit, không Direct Vector Access; một SQL warehouse tối đa `2X-Small`; chỉ serverless, không custom compute | công bố | Thiết kế v2 cho đúng một endpoint và warehouse `2X-Small`; không phụ thuộc Direct Vector Access, storage-optimized endpoint hay compute tùy biến |
| SQL warehouse hiện tại | Đúng một warehouse `Serverless Starter Warehouse`, `STOPPED`, `2X-Small`, tự dừng sau 10 phút | quan sát | Kế hoạch chạy phải chịu warehouse khởi động nguội và tự dừng; không thiết kế truy vấn cần cỡ warehouse lớn hơn |
| Embedding hệ thống | Ba endpoint embedding hệ thống ở trạng thái `READY` | quan sát | Chỉ ghi nhận khả năng sẵn có; S05 không gọi embedding và không chốt mô hình embedding cho index trong sprint này |
| Ngân sách embedding offline | 888 chunk ở cấu hình chuẩn; tối đa ước lượng 150 token/chunk; tổng corpus 269.064–532.800 byte | quan sát (số học offline từ ledger) | Mọi ước lượng token trong contract phải dùng `bytes_div_4_ceil_v1` đã pin và báo kèm mẫu số; không suy chi phí thật từ phép ước lượng này |

## 2. Danh tính và xác thực đã quan sát

Lệnh `databricks auth profiles -o json` liệt kê ba profile, trong đó chỉ `AI-Incident-Commander` có `valid=true` và `default=true` (`auth_type=databricks-cli`); hai profile còn lại không hợp lệ (quan sát, `artifacts/sprint-5/s05-t03/auth-and-profiles.json`). Lệnh `databricks -p AI-Incident-Commander current-user me -o json` trả identity `active=true` kể cả khi tiến trình con đã loại `DATABRICKS_HOST`, `DATABRICKS_TOKEN` và `DATABRICKS_WAREHOUSE_ID` khỏi môi trường, nên đường profile tự thân đã dùng được trên máy này (quan sát, cùng tệp bằng chứng trên). Lần kiểm đầu phiên cho thấy ba tên biến môi trường trên hiện diện; giá trị của chúng không được ghi ở bất cứ đâu (quan sát, lệnh chỉ liệt kê tên biến; ghi chú tái lập ở `artifacts/sprint-5/s05-t03/README.md`). Phép gọi mặc định không truyền `-p` cũng trả identity đang hoạt động, khớp với profile mặc định đã nêu (quan sát).

## 3. Endpoint AI Search đã quan sát

Lệnh `databricks -p AI-Incident-Commander vector-search-endpoints get-endpoint ai-incident-endpoints -o json` trả endpoint có `id` đúng bằng `b004a9fc-51ff-4cfd-a6fa-e3b3b3f56812`, `endpoint_type=STANDARD`, `endpoint_status.state=ONLINE` với thông điệp sẵn sàng nhận tạo index và compute sẽ được cấp khi tạo index đầu tiên (quan sát, `vector-search-endpoint.json`). `list-endpoints` chỉ trả một endpoint duy nhất là endpoint này, và `num_indexes=0` (quan sát). `vector-search-indexes list-indexes ai-incident-endpoints` trả danh sách rỗng, nên endpoint chưa có index và chưa có sync nào (quan sát). Đây là trạng thái "chưa có index" mà kế hoạch Sprint 5 yêu cầu giữ nguyên trong S05.

Quyền được đọc bằng `vector-search-endpoints get-permissions <endpoint-id>`: ACL gồm một mục user trực tiếp `CAN_MANAGE` không kế thừa, một mục nhóm `admins` `CAN_MANAGE` kế thừa từ `/vector-search-endpoints`, và một mục nhóm `users` `CAN_CREATE` kế thừa (quan sát, lọc theo loại principal). Trường `creator` của endpoint trùng identity hiện tại (chỉ ghi dạng boolean trong bằng chứng), nên mục user trực tiếp `CAN_MANAGE` áp dụng cho identity đang dùng CLI (quan sát có suy luận trực tiếp từ hai phép đọc này). Danh sách mức quyền công bố của lệnh `get-permission-levels` gồm `CAN_MANAGE` và `CAN_USE`, trong đó `CAN_USE` là quyền tạo index trên endpoint (quan sát từ đầu ra lệnh).

## 4. Compute, warehouse và giới hạn công bố

| Giới hạn | Giá trị | Nhãn | Nguồn |
| --- | --- | --- | --- |
| SQL warehouse trong Free Edition | Một warehouse, cỡ tối đa `2X-Small` | công bố | [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) |
| AI Search endpoint trong Free Edition | Một endpoint, tối đa một search unit; Direct Vector Access không được hỗ trợ | công bố | [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) |
| Compute trong Free Edition | Chỉ serverless compute; không hỗ trợ cấu hình compute tùy biến | công bố | [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) |
| Job đồng thời trong Free Edition | Tối đa 5 job task đồng thời mỗi account | công bố | [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) |
| Index trên mỗi endpoint (nền tảng chung) | 50 | công bố | [AI Search](https://docs.databricks.com/aws/en/ai-search/ai-search) |
| Embedding dimension mỗi index (nền tảng chung) | 4096 | công bố | [AI Search](https://docs.databricks.com/aws/en/ai-search/ai-search) |
| Cỡ cột nguồn embedding cho Delta Sync index (nền tảng chung) | 32.764 byte | công bố | [AI Search](https://docs.databricks.com/aws/en/ai-search/ai-search) |

Các trần chung của nền tảng ở ba dòng cuối không thay thế trần Free Edition chặt hơn cho workspace này; T02 phải thiết kế theo giao của hai tập giới hạn, tức theo trần Free Edition.

Trên workspace, `warehouses list` trả đúng một warehouse `Serverless Starter Warehouse` ở trạng thái `STOPPED`, `cluster_size=2X-Small`, `auto_stop_mins=10`, `enable_photon=true`, loại `PRO` (quan sát, `warehouses-and-clusters.json`). `warehouses get-workspace-warehouse-config` trả `enable_serverless_compute=true` với cả hai loại warehouse `CLASSIC` và `PRO` được bật (quan sát). ACL của warehouse gồm một mục user `IS_OWNER` trực tiếp, nhóm `users` `CAN_USE` trực tiếp và nhóm `admins` `CAN_MANAGE` kế thừa (quan sát, lọc theo loại principal). `clusters list` trả danh sách rỗng, tức không có classic cluster nào đang tồn tại, dù identity có entitlement `allow-cluster-create` (quan sát). `jobs list` đếm được 3 job, đây là số job tồn tại chứ không phải số job đồng thời, nên không suy ra mức sử dụng quota 5 job đồng thời từ con số này (quan sát cho số đếm; cách hiểu quota là công bố theo bảng trên).

Số học quan sát khớp các trần Free Edition công bố (một endpoint; một warehouse `2X-Small`; không classic cluster), nhưng CLI không trả trường edition hay trạng thái xác minh danh tính của account, nên nhãn edition của workspace là `chưa xác minh` (chưa xác minh). Thiết kế theo trần công bố vẫn an toàn nếu edition thực tế cao hơn, và là bắt buộc nếu edition đúng là Free Edition.

Ba serving endpoint có task `llm/v1/embeddings` đều `READY`: `databricks-gte-large-en` (served entity `system.ai.gte_large_en_v1_5`), `databricks-bge-large-en` (`system.ai.bge_large_en_v1_5`) và `databricks-qwen3-embedding-0-6b` (`system.ai.qwen3-embedding-0-6b`), trên tổng 11 serving endpoint (quan sát, `serving-endpoints-embeddings.json`). Preflight không gọi endpoint nào trong ba endpoint này.

## 5. Ngân sách embedding offline

Đầu vào là ledger đã chốt ở mục 3.7–3.8 của [mục tiêu dữ liệu v2](synthetic-data-targets.md): 64 `document_id`, 108 file, 528 section, ngân sách giao 8.192 byte/lượt, phương pháp token `bytes_div_4_ceil_v1` là `ceil(utf8_bytes / 4)` cho từng chunk, và cấu hình chunk chuẩn `section / 600 byte / overlap 0`. Toàn bộ phép tính dưới đây chạy offline trong `probe.py` và ghi tại `embedding-budget.json`; không có lệnh gọi embedding nào được thực hiện.

Lớp độ dài section đã chốt là 264 section thuộc 200–600 byte, 168 section thuộc 601–1.200 byte và 96 section thuộc 1.201–1.800 byte. Tổng byte của corpus bị chặn cứng bởi hai đầu mút của các lớp:

$$
264 \times [200,600] + 168 \times [601,1200] + 96 \times [1201,1800] = [269.064,\ 532.800]\ \text{byte}
$$

Chia cho 4 theo `bytes_div_4_ceil_v1` cho tổng token ước lượng nằm trong khoảng 67.266–133.200, cộng tối đa 888 token do mỗi phép `ceil()` trên từng chunk làm tròn lên dưới 1 token (số học offline). Ở cấu hình chuẩn, số chunk là $264 \times 1 + 168 \times 2 + 96 \times 3 = 888$ chunk. Mỗi chunk không vượt 600 byte nên token ước lượng tối đa của một chunk là $\lceil 600/4 \rceil = 150$ (số học offline). Hai lớp section lớn hơn bắt buộc tạo tối thiểu $168 \times 1 + 96 \times 2 = 360$ chunk đầy đúng 600 byte, nên theo nearest-rank, p95 của token chunk đã bị chặn cứng ở đúng 150: chỉ số hạng p95 là chunk thứ 844 trên 888 và 44 chunk trên cùng đều nằm trong 360 chunk đầy này (số học offline).

Phân vị còn lại phụ thuộc phân bố thật bên trong từng lớp, vốn chưa được sinh, nên được ước lượng bằng mô phỏng đồng đều trong lớp với phép chia tham lam 600 byte trên 5 seed cố định (ước lượng offline có nêu giả định, không phải số đo corpus):

| Đại lượng (mẫu số) | p50 | p95 | Max |
| --- | --- | --- | --- |
| Token chunk, 888 chunk | 129–133 | 150 | 150 |
| Byte chunk, 888 chunk | 514–532 | 600 | 600 |
| Token section, 528 section | 150 | 401–409 | ≤450 |

Số lần gọi embedding được chặn như sau, tính trên số văn bản đưa vào embedding chứ không phải số chunk nếu T02 sau này chọn grain khác (số học offline):

| Grain đưa vào embedding | Số văn bản | Token ước lượng lớn nhất của một văn bản | Nhận xét so với cửa sổ công bố |
| --- | --- | --- | --- |
| Chunk (cấu hình chuẩn) | 888 | 150 | Nằm trong cả cửa sổ 512 token của BGE Large lẫn 8.192 token của GTE Large |
| Section | 528 | 450 | Vẫn dưới 512 token của BGE Large nhưng chỉ dư khoảng 62 token ước lượng, và phép ước lượng theo byte có thể lệch khỏi tokenizer thật |
| File dài | 12 file dài trong 108 file | 2.402–3.600 | Vượt cửa sổ 512 token của BGE Large; chỉ GTE Large và Qwen3-Embedding theo công bố mới chứa được toàn file |

Nếu mỗi văn bản là một request thì tổng là 888 request ở grain chunk; nếu một request chứa được 32 văn bản thì là 28 request và ở 100 văn bản là 9 request (số học offline). Giới hạn số văn bản trong một request không được preflight này xác minh, nên hai con số theo lô chỉ là kịch bản số học (chưa xác minh). Đối chiếu quota công bố, 888 request một-văn-bản-mỗi-request chiếm 0,1644% hạn mức request/giờ 540.000 của GTE Large (En) và 0,0411% hạn mức 2.160.000 của BGE Large (En) cũng như Qwen3-Embedding-0.6B (công bố cho hạn mức, số học offline cho tỷ lệ; nguồn [Foundation Model APIs limits](https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/limits/)). Bảng công bố cho ba mô hình embedding này ghi `ITPM`/`OTPM` là `N/A` và hạn mức theo request/giờ như trên (công bố). Đây là bằng chứng hạn mức theo request không phải nút thắt cho corpus 888 chunk; preflight không xác minh hạn mức theo token thực tế của workspace, vốn trang công bố hướng dẫn xem tại AI Gateway của workspace (chưa xác minh).

Cửa sổ ngữ cảnh và số chiều công bố của ba mô hình là GTE Large (En) 8.192 token và vector 1024 chiều, BGE Large (En) 512 token và 1024 chiều, Qwen3-Embedding-0.6B context dài tới khoảng 32K token và số chiều cấu hình tới 1024 (công bố, [supported models](https://docs.databricks.com/aws/en/machine-learning/foundation-model-apis/supported-models)). Cả ba đều dưới trần 4096 chiều mỗi index của AI Search (công bố, mục 4). Ngân sách giao 8.192 byte bằng đúng 2.048 token ước lượng theo `bytes_div_4_ceil_v1`, và 12 file dài 9.608–14.400 byte vẫn vượt ngân sách giao này như ledger đã chốt (số học offline trên số liệu ledger).

## 6. Chưa xác minh và bị chặn

Các mục sau chưa được xác minh trong preflight (chưa xác minh):

- Edition của workspace và trạng thái xác minh danh tính (LinkedIn) có nâng trần Free Edition hay không; CLI không trả các trường này.
- Số search unit thực tế endpoint đang được cấp và lượng DBU/quota còn lại của account; không có lệnh đọc nào trong phạm vi đã chạy trả các con số này.
- Giới hạn số văn bản trong một request embedding và tokenizer thật của từng mô hình (mọi con số token ở mục 5 là `bytes_div_4_ceil_v1`).
- Mô hình embedding sẽ dùng cho index tương lai và cách đồng bộ Delta Sync; quyết định này thuộc giai đoạn sau S05 theo kế hoạch, không phải một khoảng trống của preflight.
- Hiệu năng thực tế của warehouse `2X-Small` với các truy vấn materialize của S05; cần một lần chạy thật có kiểm soát ở các task sau.

Không có mục kiểm nào trong phạm vi được giao bị chặn vì auth: mọi lệnh đọc ở mục 2–4 đều hoàn thành qua profile mặc định hợp lệ (quan sát). Các phép thử phá hủy ngoài phạm vi (tạo index, gọi embedding) không được thực hiện theo ràng buộc của task, chứ không phải vì bị từ chối quyền.

## 7. Điều kiện T02 phải tôn trọng khi chốt contract v2

- Giữ nguyên bất biến endpoint: ghi nhận endpoint `ai-incident-endpoints` tồn tại, `ONLINE`, `STANDARD`, 0 index; S05 không tạo index/sync và không điền quyết định native/hybrid/rerank.
- Thiết kế đúng một AI Search endpoint và một SQL warehouse `2X-Small`; không phụ thuộc Direct Vector Access, storage-optimized endpoint, classic/custom compute hay warehouse lớn hơn (công bố, mục 4). Nếu contract cần một khả năng nằm ngoài các trần này, đó là ngoại lệ phải nêu tên thay vì mặc định được hỗ trợ.
- Cố định tên phương pháp token trong contract là `bytes_div_4_ceil_v1` kèm ngân sách giao 8.192 byte, và báo cáo token ở grain chunk có các chặn cứng sau: tối đa 150 token/chunk, p95 bằng 150, tổng corpus 269.064–532.800 byte tức khoảng 67.266–133.200 token theo phép chia 4 (số học offline, mục 5); p50 chỉ được trích như ước lượng mô phỏng có giả định nêu rõ cho đến khi corpus thật được đo.
- Không chốt grain embedding ở mức file cho mô hình có cửa sổ 512 token; grain chunk là grain duy nhất trong cả ba cửa sổ công bố ở max token ước lượng 150, còn grain section chỉ dư khoảng 62 token ước lượng so với cửa sổ đó (công bố cho cửa sổ, số học offline cho headroom).
- Không ghi token, host, email hay định danh workspace vào contract, tài liệu hay notebook; hướng dẫn vận hành phải nêu profile CLI theo tên (`AI-Incident-Commander`) thay vì giá trị bí mật (quan sát cho profile hợp lệ, mục 2).
