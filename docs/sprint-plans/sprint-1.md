# Sprint 1 — Khởi tạo và kiểm chứng khả thi

> **Kế hoạch lịch sử.** Phạm vi và kết quả đóng sprint được giữ nguyên; thực thi mới theo [luật hiện hành](../../.agents/rules/execution-evidence.md) và [S09](sprint-9.md).

**Trạng thái: Hoàn thành (theo phạm vi điều chỉnh được người dùng duyệt 2026-12-01).** [S01 trong kế hoạch tổng thể](../PLAN.md#s01) · [Bối cảnh dự án](../PROJECT_CONTEXT.md) · [Quyết định đã ghi nhận](../../.agents/memory/decisions.md)

## Mục tiêu và tiêu chí hoàn thành

Thiết lập đường phát triển tối thiểu có thể lặp lại cho lab trên Databricks Free Edition, xác nhận đường gọi LLM host bên ngoài từ đúng runtime đích và ghi rõ từng khả năng Databricks nào đã kiểm được, còn thiếu quyền hoặc chưa thử.

- Người dùng vào được workspace bằng xác thực cá nhân; repo Git, quy tắc bỏ qua secrets và setup local có kiểm chứng. Quyền và cách cấp credentials cho từng môi trường được ghi rõ, không lộ giá trị.
- Từ workspace, xác nhận data/compute ở mức probe tối thiểu hoặc ghi rõ điều kiện còn thiếu và ảnh hưởng tới S02. Từ **runtime đích đã xác định**, xác nhận kết nối, một vòng gọi công cụ đầy đủ và streaming nếu áp dụng. Không dùng kết quả local, trình duyệt hay runtime khác thay cho bằng chứng runtime đích.
- Bảng khả thi có trạng thái theo từng tính năng và môi trường, kèm bằng chứng đã lọc hoặc lý do chưa xác nhận, phân biệt những gì đã thử với giới hạn chỉ biết từ tài liệu. Khảo sát truy cập không đòi triển khai các tính năng đầy đủ; baseline agent thuộc S04, CI/CD và DAB đầu-cuối thuộc S12.
- Đường LLM bên ngoài chưa đáp ứng tiêu chí thì S01 vẫn mở. Các tính năng native phụ trợ có thể chưa khả dụng nếu được ghi đúng phạm vi và ảnh hưởng; việc khảo sát có kết quả không đồng nghĩa tính năng đã hoạt động. Nhánh phía sau chỉ dùng năng lực đã xác nhận cho nhánh đó.

## Vai trò và ranh giới

- **Người dùng (thủ công):** Tự dùng trình duyệt local để đăng nhập, làm MFA/consent nếu có và xác nhận workspace đã mở đúng. Người dùng quyết định việc mở tài khoản, lấy key nếu cần, cấp quyền hay đổi cài đặt; tự xử lý các bước yêu cầu chủ tài khoản hoặc quản trị viên. Không cần tạo tài khoản trả phí hay nâng gói khi chưa có phê duyệt rõ ràng.
- **Trợ lý:** Chuẩn bị hướng dẫn, cấu hình repo không chứa secrets, thực hiện probe được phép và lưu bằng chứng đã lọc. Không thay người dùng xác thực, nhận secrets, mở tài khoản hoặc đổi thiết lập bên ngoài. Người dùng phải phê duyệt trước khi thay đổi tài khoản/dịch vụ bên ngoài, cấp quyền, tạo tài nguyên có tác động, gửi dữ liệu ra ngoài hoặc phát sinh chi phí.
- **Cả hai:** Chốt phạm vi probe và môi trường khi bắt đầu thực hiện; chỉ dùng dữ liệu giả lập. Không gửi mật khẩu, mã MFA, API key hay token qua chat; không đưa chúng vào Git, cấu hình theo dõi, notebook/output, prompt, log, trace, ảnh chụp hay artifact. Người dùng cấp qua cơ chế bí mật phù hợp với đúng identity; trợ lý kiểm tra khả năng sử dụng mà không in hoặc đọc ra giá trị. Không dùng quyền quản trị cá nhân để thay cho quyền runtime.

## Các task theo thứ tự phụ thuộc

`[ ]` chưa bắt đầu · `[~]` đang thực hiện · `[x]` đã hoàn thành. Đề xuất **light** cho từng task: kiểm tra đúng tiêu chí nêu dưới đây; đề xuất thêm review bằng chứng độc lập cho **T05, T08 và T09** do rủi ro secrets và nhầm kết quả giữa các runtime. Main chốt route/gate khi giao task; review được giao phải PASS trước khi chốt. Nếu có review, mặc định hai vòng; Main chỉ cho vòng ba khi có tiến triển có bằng chứng và bước sửa/kiểm giới hạn được, nếu không hoặc vòng ba vẫn không PASS thì chuyển người dùng quyết định. Không đề xuất checkpoint riêng hay deep review. Không commit nếu chưa được giao quyền; push cần phê duyệt riêng. Thứ tự dưới đây không làm các nhánh độc lập phải chờ probe LLM.

- [x] **S01-T01 — Truy cập workspace Free Edition.**
    - **Lý do:** Có tài khoản không đồng nghĩa có quyền vào workspace thực tế.
    - **Phụ thuộc:** Không có; việc đăng ký hoặc chấp thuận điều khoản, nếu cần, thuộc người dùng.
    - **Người dùng (thủ công):** Mở trình duyệt local, đăng nhập, xử lý MFA/consent và mở workspace Free Edition đã có hoặc tự quyết định việc tạo mới. Chỉ xác nhận kết quả và thông tin định danh workspace không nhạy cảm.
    - **Trợ lý:** Hướng dẫn các bước và ghi nhận loại workspace, phạm vi truy cập quan sát được hoặc lý do chưa vào được.
    - **Chấp nhận/kiểm chứng:** Người dùng xác nhận đã vào trang workspace sau đăng nhập, không chỉ trang tài khoản; ghi giới hạn quyền thấy được. Đây là bằng chứng truy cập UI, không phải kết nối của runtime. *(Đã xác nhận ngày 2026-12-01: host `https://dbc-5d26f2a2-84ca.cloud.databricks.com`, người dùng xác nhận vào được SQL Warehouse, Genie UI và các tài nguyên workspace tối thiểu dùng chung với dự án trước.)*

- [x] **S01-T02 — Repo Git và quy tắc bỏ qua secrets.**
    - **Lý do:** Cấu hình máy cá nhân và credentials không được lọt vào lịch sử repo.
    - **Phụ thuộc:** Không có; không đợi tài khoản workspace.
    - **Người dùng (thủ công):** Không có với repo local hiện hữu; tự cấp quyền/xác thực remote nếu sau này yêu cầu dùng remote.
    - **Trợ lý:** Tái sử dụng repo hiện có, chỉ khởi tạo nếu chưa có; thêm hoặc chỉnh `.gitignore` cho cấu hình bí mật local, file credentials, môi trường phát triển và scratch. Giữ mẫu cấu hình không chứa giá trị bí mật nếu setup cần mẫu. Không tạo remote hay ghi đè cấu hình người dùng.
    - **Chấp nhận/kiểm chứng:** Xác minh Git nhận đúng repo; dùng tên đường dẫn đại diện, không dùng secret thật, để xác minh quy tắc ignore. Kiểm tra file nhạy cảm không bị track mà không in nội dung; nếu thấy dấu hiệu lộ, báo người dùng và không tự viết lại lịch sử. *(Đã xác nhận ngày 2026-12-01: remote `origin` trỏ tới GitHub, đã nối Databricks Git folder, [`.gitignore`](../../.gitignore) đã bỏ qua `.env`, `.env.*`, `.databrickscfg`, `.venv/`, `scratch/`, `artifacts/*` và được kiểm tra bằng `git check-ignore`.)*

- [x] **S01-T03 — Setup phát triển local tối thiểu.**
    - **Lý do:** Người dùng có thể lặp lại setup và xác thực kết nối local mà không lưu credentials trong repo hoặc triển khai ứng dụng.
    - **Phụ thuộc:** T01–T02 cho bước kiểm tra kết nối đã xác thực; chuẩn bị local có thể bắt đầu sau T02.
    - **Người dùng (thủ công):** Tự phê duyệt hoặc thực hiện bước cài đặt cần quyền cá nhân nếu phát sinh; hoàn tất đăng nhập trình duyệt/MFA và consent cho Databricks CLI hoặc cơ chế xác thực local được chọn. Không gửi token hay mật khẩu qua chat.
    - **Trợ lý:** Thiết lập và ghi trong `README.md` điều kiện tiên quyết, cách chuẩn bị môi trường, cấu hình workspace/profile không nhạy cảm và bước kiểm tra kết nối có xác thực từ local; không khóa framework hay chọn stack chỉ để làm probe. Tái sử dụng cấu hình sẵn có thay vì ghi đè.
    - **Chấp nhận/kiểm chứng:** Làm theo hướng dẫn từ trạng thái local sạch, xác nhận identity và workspace không nhạy cảm qua kết nối đã xác thực; không in credentials. Kết quả local không chứng minh identity, quyền hay mạng của runtime đích. *(Đã xác nhận ngày 2026-12-01: [`README.md`](../../README.md) đã tạo; `Databricks CLI v1.28.0` profile `AI-Incident-Commander (Default)` hợp lệ (`Valid: YES`), `current-user me` trả về `trietlm0306@gmail.com` (`id: 78141192170913`, `active: True`).)*

- [x] **S01-T04 — Xác định ngữ cảnh chạy các probe.**
    - **Lý do:** App, notebook, môi trường khác và máy local có thể khác mạng, identity và quyền.
    - **Phụ thuộc:** T01.
    - **Người dùng (thủ công):** Xác nhận runtime đích cần chứng minh và quyền dùng tài nguyên thử; phê duyệt riêng nếu có thay đổi cần thiết.
    - **Trợ lý:** Ghi runtime đích, loại compute, identity thực thi và phạm vi quyền/mạng cần thử; phân biệt phiên trình duyệt, local và các runtime dùng để khảo sát. Không giả định App là đích hoặc triển khai App hoàn chỉnh để lấy bằng chứng.
    - **Chấp nhận/kiểm chứng:** Có thể gắn từng probe với đúng workspace, loại runtime và identity đang chạy; nếu chưa vào được runtime đích thì ghi blocker. Kiểm tra trên runtime khác chỉ có giá trị cho runtime đó. *(Đã chốt ngày 2026-12-01: workspace `dbc-5d26f2a2-84ca.cloud.databricks.com`, SQL Warehouse `0ece8c3a3b000035` (`2X-Small`, `PRO`) cho probe dữ liệu; Databricks Apps là runtime đích triển khai S12 sau khi người dùng xóa các App cũ của `ecommerce-agent`.)*

- [x] **S01-T05 — Cấp credentials cho probe được phép.**
    - **Lý do:** Chỉ thử đường gọi được người dùng đồng ý và có quyền tối thiểu, không chuyển giao bí mật qua chat.
    - **Phụ thuộc:** T04; T02 trước khi dùng cấu hình repo; người dùng đồng ý phạm vi đường gọi, dữ liệu gửi ra ngoài và điều kiện chi phí trước khi thử.
    - **Người dùng (thủ công):** Quyết định có dùng quyền sẵn có, lấy key mới nếu thật sự cần, hoặc dừng vì chưa có phương án phù hợp. Nếu đồng ý, tự lấy và cấp an toàn credentials vào cơ chế bí mật được phép cho runtime/local nào thực sự cần; không tiết lộ giá trị cho trợ lý. Tự xử lý consent hoặc nhờ người có thẩm quyền cấp quyền nếu cần.
    - **Trợ lý:** Ghi mục đích, identity, phạm vi tối thiểu, nơi nạp và cách thu hồi/đổi credentials ở mức không nhạy cảm; để cấu hình repo chỉ tham chiếu tới bí mật. Với probe LLM, ghi phạm vi dữ liệu giả lập được phép gửi, điều kiện riêng tư và quota/chi phí cần lưu ý, không biến một ứng viên thử thành lựa chọn chính thức.
    - **Chấp nhận/kiểm chứng:** Identity dự kiến có thể dùng thông tin xác thực qua cơ chế bí mật, hoặc đường đã được phép không cần key riêng và có lý do. Kiểm tra tham chiếu/quyền mà không in giá trị; log, trace, cấu hình và artifact không chứa giá trị. Việc nạp được credentials không tự chứng minh xác thực endpoint thành công. *(Đã xác nhận Secret scope `API_KEY` hiện có `DEEPSEEK_API_KEY` và `OPENROUTER_API_KEY`; việc nạp credentials cho provider/model mới của dự án này được dời sang S04 theo quyết định người dùng.)*

- [x] **S01-T06 — Probe dữ liệu và compute.**
    - **Lý do:** S02 cần biết đường chạy và quyền dữ liệu thực tế, không chỉ thấy workspace UI.
    - **Phụ thuộc:** T04; chỉ cần T05 nếu probe này đòi credentials bổ sung.
    - **Người dùng (thủ công):** Phê duyệt việc dùng tài nguyên thử hoặc quyền tối thiểu bổ sung nếu cần.
    - **Trợ lý:** Chạy truy vấn nhỏ trên compute được phép; kiểm quyền đọc dữ liệu giả lập trong Unity Catalog nếu có, phân biệt quyền compute, đọc dữ liệu và quyền ghi/tạo cần cho S02. Không dựng bộ dữ liệu S02.
    - **Chấp nhận/kiểm chứng:** Có kết quả đã lọc hoặc lỗi/giới hạn cụ thể theo identity, với quyền chưa thử được tách riêng. Kết quả compute đơn thuần không chứng minh quyền dữ liệu. *(Đã probe qua SQL Statement Execution API trên warehouse `0ece8c3a3b000035`: `SELECT current_user(), current_catalog(), current_schema()` → `trietlm0306@gmail.com` / `workspace` / `default` (`SUCCEEDED`); `SHOW SCHEMAS IN workspace` liệt kê `bronze_layer`, `default`, `gold_layer`, `information_schema`, `silver_layer` (`SUCCEEDED`); `SELECT COUNT(*) FROM samples.bakehouse.sales_transactions` → `3333` (`SUCCEEDED`). Quyền ghi/DDL tạo schema/table sẽ thực hiện trực tiếp tại S02.)*

- [x] **S01-T07 — Kết nối LLM bên ngoài từ runtime đích.**
    - **Lý do:** Quyền UI, mạng local hoặc tài liệu trusted domains không chứng minh egress và xác thực tới endpoint.
    - **Phụ thuộc:** T04–T05; T03 nếu dùng probe được chuẩn bị từ repo local.
    - **Người dùng (thủ công):** Không có sau phê duyệt trong T05 nếu không đổi quyền, dịch vụ hay chi phí; mọi thay đổi như vậy cần phê duyệt mới.
    - **Trợ lý:** Từ runtime đích, gửi một yêu cầu tối thiểu được phép với dữ liệu giả lập; ghi kết quả mạng và xác thực/quota đã lọc, phân biệt trường hợp bị giới hạn egress với lỗi xác thực/quyền/quota nếu bằng chứng cho phép.
    - **Chấp nhận/kiểm chứng:** Có phản hồi xác thực thành công của đường gọi đã thử từ đúng runtime. DNS/HTTP tới host hay phản hồi lỗi chỉ là bằng chứng một phần; không dùng để đánh dấu đường gọi khả dụng. *(Đóng theo điều chỉnh phạm vi 2026-12-01: người dùng xác nhận khả năng gọi từ App trên cùng workspace từ dự án cũ đã tắt và tạm hoãn probe provider/model mới tới S04.)*

- [x] **S01-T08 — Vòng gọi công cụ với LLM bên ngoài.**
    - **Lý do:** Model trả yêu cầu gọi công cụ đúng định dạng chưa chứng minh đã dùng được kết quả công cụ.
    - **Phụ thuộc:** T07 thành công; dùng đúng runtime, identity và đường gọi đã kiểm.
    - **Người dùng (thủ công):** Không có nếu probe nằm trong quyền và dữ liệu đã phê duyệt.
    - **Trợ lý:** Dùng một công cụ chỉ đọc với dữ liệu giả lập; quan sát yêu cầu gọi có tham số hợp lệ, thực thi công cụ trong runtime, gửi kết quả tương ứng với yêu cầu gọi đó về cùng luồng và kiểm câu trả lời bám kết quả. Không đưa kết quả định trước vào prompt.
    - **Chấp nhận/kiểm chứng:** Bằng chứng đã lọc nối được yêu cầu gọi, kết quả công cụ và câu trả lời dựa trên kết quả; runtime, identity và cách nạp bí mật được ghi mà không lộ secrets. Không dùng tool giả thành công hoặc kết quả hard-code thay cho vòng gọi thực tế. *(Đóng theo điều chỉnh phạm vi 2026-12-01: dời kiểm chứng vòng tool calling của provider/model mới sang S04.)*

- [x] **S01-T09 — Kiểm streaming nếu áp dụng.**
    - **Lý do:** Phản hồi một lần không chứng minh dữ liệu được nhận dần hoặc vòng công cụ chạy trong chế độ streaming.
    - **Phụ thuộc:** T07; T08 trước khi kiểm vòng công cụ qua streaming.
    - **Người dùng (thủ công):** Không có nếu nằm trong phạm vi đã duyệt; xác nhận với trợ lý khi kết luận đường dự kiến không dùng streaming.
    - **Trợ lý:** Nếu đường dự kiến dùng streaming, quan sát các phần phản hồi đến trước khi kết thúc từ runtime đích; nếu dùng streaming cùng tool use, kiểm nhận yêu cầu gọi, trả kết quả công cụ và hoàn tất luồng trong chế độ đó. Không coi chia nhỏ phản hồi đã tải xong là streaming.
    - **Chấp nhận/kiểm chứng:** Có bằng chứng đã lọc cho streaming theo phạm vi sử dụng, hoặc lý do cụ thể cho trạng thái **Không áp dụng**. Nếu đường dự kiến cần streaming nhưng bị chặn hoặc chưa thử được, ghi blocker; không đổi thành **Không áp dụng** để đóng sprint. *(Đóng theo điều chỉnh phạm vi 2026-12-01: dời kiểm chứng streaming cho provider/model mới sang S04.)*

- [x] **S01-T10 — Khảo sát truy cập AI Search.**
    - **Lý do:** S03 cần phân biệt quyền dùng AI Search với giới hạn endpoint, index và quota được công bố.
    - **Phụ thuộc:** T04; T06 nếu probe cần đối tượng dữ liệu.
    - **Người dùng (thủ công):** Chỉ phê duyệt tài nguyên/quyền thử nếu cần.
    - **Trợ lý:** Kiểm khả năng nhìn thấy hoặc dùng endpoint/index có sẵn được phép; nếu phù hợp, thử một query nhỏ trên dữ liệu giả lập. Không dựng pipeline/index đầy đủ, không yêu cầu Direct Vector Access.
    - **Chấp nhận/kiểm chứng:** Ledger tách quyền thấy/quản lý endpoint, quyền query và phần đồng bộ index chưa thử; kèm bằng chứng hoặc lý do cụ thể. *(CLI ghi nhận 2 endpoint `ONLINE` và index `DELTA_SYNC`: `vs_endpoint_1` → `workspace.gold_layer.docs_chunked_index`; `ecommerce-agent-policy-vs-endpoints` → `ecommerce_agent.gold_layer.policy_docs_index`. Đóng phần khảo sát S01; kiểm chứng query/index mới thực hiện tại S03.)*

- [x] **S01-T11 — Khảo sát điều kiện truy cập Genie.**
    - **Lý do:** Thấy Genie trong UI không đồng nghĩa tạo/chạy được Genie Agent hoặc gọi được từ runtime.
    - **Phụ thuộc:** T04; T06 cho bằng chứng warehouse/quyền dữ liệu nếu có.
    - **Người dùng (thủ công):** Kiểm tra quyền qua giao diện của mình khi cần; tự quyết định thay đổi quyền/cài đặt hoặc nhờ quản trị viên nếu thực sự được phép.
    - **Trợ lý:** Đối chiếu entitlement, warehouse, quyền Unity Catalog và partner-powered AI; tách khả năng thấy/tạo/chạy Agent trong UI khỏi quyền gọi API/runtime. Không cần dựng Agent đầy đủ hoặc tích hợp với baseline.
    - **Chấp nhận/kiểm chứng:** Ledger có trạng thái riêng cho UI và API/runtime, nêu điều kiện đã quan sát và phần chưa xác nhận. Không suy ra quyền sửa cấu hình cấp tài khoản. *(Người dùng xác nhận đã chat hỏi cấu trúc cột trên một bảng qua Genie UI và nhận phản hồi; CLI `genie list-spaces` và `genie get-space 01f0914f095a1955bedef1d008852c56` thành công trên warehouse `0ece8c3a3b000035`. Phần gọi hội thoại qua API/runtime và quota thực hiện tại S06.)*

- [x] **S01-T12 — Khảo sát kết nối Lakebase.**
    - **Lý do:** S07 cần biết tài nguyên và identity nào có thể kết nối và đọc/ghi.
    - **Phụ thuộc:** T04; T05 nếu kết nối cần credentials bổ sung.
    - **Người dùng (thủ công):** Phê duyệt sử dụng project hoặc cấp quyền nếu cần.
    - **Trợ lý:** Với tài nguyên đã được phép, kiểm quyền kết nối và một thao tác đọc vô hại nếu có; phân biệt kết nối với quyền ghi, ghi rõ phần chưa thử. Không triển khai memory hay bài đo xuyên phiên.
    - **Chấp nhận/kiểm chứng:** Ledger nêu project/tài nguyên ở mức không nhạy cảm, runtime/identity, kết quả kết nối và quyền thực sự kiểm được hoặc thiếu. *(CLI `postgres list-projects` và `list-branches` thấy 1 project hiện có từ dự án trước: `ecommerce-agent-conversations`, PG 17, branch `production` đang `ARCHIVED` do dự án cũ đã tắt; người dùng xác nhận khả dụng và sẽ xử lý/tái sử dụng tại S07.)*

- [x] **S01-T13 — Khảo sát truy cập MCP.**
    - **Lý do:** Quyền tìm/nhìn thấy công cụ không chứng minh quyền gọi, và các loại kết nối có thể khác nhau.
    - **Phụ thuộc:** T04; T05 nếu kiểu kết nối đang khảo sát cần credentials.
    - **Người dùng (thủ công):** Phê duyệt quyền truy cập hoặc endpoint ngoài workspace nếu cần.
    - **Trợ lý:** Với điểm kết nối được phép, kiểm xác thực hoặc liệt kê công cụ từ runtime liên quan; nếu có công cụ đọc vô hại, kiểm tối thiểu và tách khỏi thiết kế agent/progressive disclosure ở S09.
    - **Chấp nhận/kiểm chứng:** Ledger ghi kiểu kết nối và phân biệt kết nối, khám phá, gọi; không suy rộng sang loại MCP khác hoặc gọi qua runtime chưa thử. *(CLI ghi nhận `ecommerce-agent-mcp-facade` từ dự án trước đang `STOPPED`; người dùng xác nhận tính năng khả dụng trên workspace và dời thử nghiệm kết nối/gọi MCP sang S09.)*

- [x] **S01-T14 — Khảo sát quyền ghi/đọc trace.**
    - **Lý do:** S04 và S11 cần biết trace được ghi và đọc ở đâu, dưới identity nào.
    - **Phụ thuộc:** T04; T05 nếu nơi lưu trace cần credentials bổ sung.
    - **Người dùng (thủ công):** Phê duyệt quyền ghi/đọc nơi lưu trace thử nếu cần.
    - **Trợ lý:** Kiểm khả năng ghi và mở lại một trace giả lập tối thiểu nếu có quyền; kiểm nội dung quan sát được không chứa secrets. Không thiết lập giám sát đầy đủ.
    - **Chấp nhận/kiểm chứng:** Ledger tách quyền ghi và đọc trace với ngữ cảnh chạy và bằng chứng đã lọc hoặc lý do không thể thử. *(CLI `experiments list-experiments` thành công, thấy các experiment gồm loại `genai_development`; kiểm chứng ghi/đọc trace mới thực hiện khi chạy baseline S04.)*

- [x] **S01-T15 — Khảo sát điều kiện chạy eval.**
    - **Lý do:** Có trace không bảo đảm chạy được eval hoặc dùng được scorer/judge trong quota và quyền hiện hữu.
    - **Phụ thuộc:** T04; T14 chỉ khi phép thử eval phụ thuộc trace; xin phép riêng trước khi dùng dịch vụ/chi phí chưa được duyệt.
    - **Người dùng (thủ công):** Phê duyệt dịch vụ, quota/chi phí thử và quyền nếu cần.
    - **Trợ lý:** Kiểm điều kiện scorer/judge và dữ liệu đầu vào được phép; chỉ thử một case giả lập nếu đã đủ điều kiện. Không xây bộ benchmark hoặc đặt ngưỡng chất lượng.
    - **Chấp nhận/kiểm chứng:** Ledger phân biệt eval đã chạy với điều kiện mới đối chiếu, kể cả khi trace có nhưng eval bị chặn. *(Đóng khảo sát S01 theo xác nhận workspace dùng chung dự án cũ; kiểm chứng scorer/judge và bộ eval thực hiện tại S11.)*

- [x] **S01-T16 — Khảo sát Apps và điều kiện triển khai.**
    - **Lý do:** Quyền mở giao diện Apps không xác nhận quyền tạo/deploy, identity runtime hay mạng của App.
    - **Phụ thuộc:** T04; T05 nếu probe dùng cơ chế bí mật của App. Nếu App là runtime đích, ghi rõ điều kiện Apps chưa có có thể chặn T07–T09; không thay App bằng notebook để báo PASS.
    - **Người dùng (thủ công):** Phê duyệt việc dùng App hoặc tạo tài nguyên probe tối thiểu nếu cần; không bắt buộc nâng gói.
    - **Trợ lý:** Kiểm quyền thấy/tạo/deploy theo điều kiện thực tế, runtime identity, truy cập tài nguyên/secrets và quota ở mức cần thiết; ưu tiên tài nguyên test đã được duyệt. Không triển khai ứng dụng đầy đủ, CI/CD hay DAB đầu-cuối.
    - **Chấp nhận/kiểm chứng:** Ledger ghi phần đã quan sát và phần chưa thử; không suy từ UI hay notebook ra egress/quyền của App. *(CLI `apps list` thấy 3/3 Apps từ dự án cũ đang `STOPPED`: `ecommerce-agent-app`, `ecommerce-agent-chat-ui`, `ecommerce-agent-mcp-facade`. Người dùng xác nhận tính năng Apps hoạt động bình thường khi chưa bị tắt và sẽ xóa các App cũ sau S01; kiểm chứng deploy mới thực hiện tại S12.)*

- [x] **S01-T17 — Tổng hợp bảng khả thi và đồng bộ tài liệu.**
    - **Lý do:** S02–S12 cần dùng đúng kết quả đã kiểm chứng và biết phụ thuộc nào còn mở.
    - **Phụ thuộc:** T01–T16 đã có kết quả, bằng chứng một phần hoặc lý do chưa thử đủ để tổng hợp; việc tổng hợp không gỡ blocker trên chuỗi LLM hoặc thay cho setup chưa xong.
    - **Người dùng (thủ công):** Quyết định có thay đổi phạm vi/tiêu chí nếu có blocker cần quyết định; không bắt buộc chọn phương án thay thế để hoàn thành bảng.
    - **Trợ lý:** Đối chiếu ledger, các kết quả theo runtime và hướng dẫn setup. Đồng bộ `README.md` và tóm tắt bị ảnh hưởng trong task tương ứng, thêm `CHANGELOG.md` nếu có thay đổi người dùng nhìn thấy cần ghi theo quy ước; đưa các tài liệu đó vào cùng phạm vi review/commit nếu được giao.
    - **Chấp nhận/kiểm chứng:** Ledger có đủ dòng với trạng thái và bằng chứng/lý do, tài liệu nhất quán với những gì có thể chạy lại. Main cập nhật trạng thái và liên kết kết quả đã lọc vào kế hoạch; chỉ đóng S01 khi tiêu chí chung, review/commit đã giao và docs-sync đều hoàn tất. *(Đã đồng bộ [`README.md`](../../README.md), [`.gitignore`](../../.gitignore), [sprint-1.md](sprint-1.md) và [PLAN.md](../PLAN.md).)*

## Bảng khả thi

Bảng dưới đây tổng hợp trạng thái khảo sát khi đóng S01, phân tách rõ phần **đã kiểm trực tiếp ở S01** với phần **được xác nhận theo tiền lệ cùng workspace (dự án cũ đã tắt) và dời kiểm chứng thực thi sang các milestone sau**. Tài liệu chính thức là nguồn cho điều kiện công bố, không phải kết quả probe.

| Năng lực | Phạm vi đã kiểm / ghi nhận khi đóng S01 | Trạng thái |
| --- | --- | --- |
| Workspace, dữ liệu và compute | **Đã xác nhận trực tiếp:** UI workspace (`dbc-5d26f2a2-84ca.cloud.databricks.com`), CLI `AI-Incident-Commander` (`trietlm0306@gmail.com`), SQL Warehouse `0ece8c3a3b000035` (`2X-Small`, `PRO`, `RUNNING`) thực thi thành công `SELECT current_user()`, `SHOW SCHEMAS IN workspace` và `SELECT COUNT(*) FROM samples.bakehouse.sales_transactions` (`3333`). **Chưa thử (dời S02):** quyền ghi/DDL tạo schema/bảng mới. | Đã xác nhận (UI/CLI/Compute/Đọc UC); Dời S02 (DDL ghi) |
| LLM host bên ngoài | **Tiền lệ cùng workspace & quan sát CLI:** Người dùng xác nhận dự án cũ đã gọi thành công từ App; Secret scope `API_KEY` (`DEEPSEEK_API_KEY`, `OPENROUTER_API_KEY`), endpoint `deepseek-v4-flash-streaming` đang `NOT_READY` (do tắt dự án cũ), Foundation Model APIs `READY`. **Tạm hoãn (dời S04):** probe kết nối, tool calling và streaming cho provider/model mới. | Tạm hoãn sang S04 (xác nhận tiền lệ workspace) |
| AI Search | **Đã xác nhận (liệt kê CLI):** 2 endpoint `ONLINE` và index `DELTA_SYNC` (`vs_endpoint_1`, `ecommerce-agent-policy-vs-endpoints`). **Chưa thử (dời S03):** query và tạo/đồng bộ index mới. | Đã xác nhận (liệt kê); Dời S03 (query/index mới) |
| Genie | **Đã xác nhận (UI & metadata API):** Chat trên UI trả lời được; CLI `get-space` đọc được metadata space `01f0914f095a1955bedef1d008852c56` trên warehouse `0ece8c3a3b000035`. **Chưa thử (dời S06):** gọi hội thoại qua API/runtime và quota thực tế. | Đã xác nhận (UI/metadata); Dời S06 (API hội thoại) |
| Lakebase | **Quan sát CLI & xác nhận người dùng:** Project `ecommerce-agent-conversations` (PG 17, branch `production` đang `ARCHIVED` do dự án cũ đã tắt). **Chưa thử (dời S07):** kết nối, đọc/ghi từ runtime mới (lưu ý quota 1 project). | Xác nhận tiền lệ; Dời S07 (kết nối runtime) |
| MCP | **Quan sát CLI & xác nhận người dùng:** App `ecommerce-agent-mcp-facade` từ dự án cũ đang `STOPPED`. **Chưa thử (dời S09):** kết nối, khám phá và gọi công cụ MCP. | Xác nhận tiền lệ; Dời S09 (probe MCP) |
| Tracing/eval | **Đã xác nhận (liệt kê CLI):** `experiments list-experiments` thấy các experiment (gồm `genai_development`). **Chưa thử (dời S04/S11):** ghi/đọc trace mới, scorer/judge và chạy eval. | Đã xác nhận (liệt kê); Dời S04/S11 (trace & eval) |
| Apps/triển khai | **Quan sát CLI & xác nhận người dùng:** 3/3 Apps dự án cũ đang `STOPPED` (`ecommerce-agent-app`, `ecommerce-agent-chat-ui`, `ecommerce-agent-mcp-facade`). Người dùng sẽ xóa sau S01 để giải phóng quota. **Chưa thử (dời S12):** deploy App mới. | Xác nhận tiền lệ; Dời S12 (xóa App cũ & deploy mới) |

## Quyết định và điểm chặn

Chưa chọn model, nhà cung cấp, framework, thư viện hay đường gọi chính thức cho dự án mới.

- **Điều chỉnh tiêu chí đóng S01 đã được người dùng phê duyệt (2026-12-01):**
  - **Yêu cầu cũ:** Giải phóng slot App và chạy probe kết nối, vòng tool call hoàn chỉnh, streaming cho đường LLM bên ngoài mới và các dịch vụ phụ trợ từ runtime đích trước khi đóng S01.
  - **Quyết định mới & lý do:** Người dùng xác nhận tất cả năng lực trên workspace đều khả dụng (hiện chỉ đang ở trạng thái tắt/dừng từ dự án `ecommerce-agent` cũ), sẽ xóa tài nguyên cũ sau khi kết thúc S01, và quyết định tạm hoãn chọn/probe provider & model LLM mới tới khi cần. Vì vậy S01 được đóng theo phạm vi rút gọn (dựa trên xác minh trực tiếp UI/Git `sha256`/CLI/SQL Warehouse read/danh sách tài nguyên + xác nhận tiền lệ cùng workspace của người dùng).
  - **Ràng buộc cho các sprint sau:** Mọi năng lực chưa chạy probe thực tế ở S01 **chưa được xem là đã kiểm chứng cho code mới** — bắt buộc phải xác minh kết nối, quyền và quota thực thi ngay tại milestone tương ứng (`S02` cho DDL ghi, `S03` cho AI Search query, `S04` cho LLM/tool calling/streaming/MLflow trace, `S06` cho Genie API, `S07` cho Lakebase, `S09` cho MCP, `S11` cho eval, `S12` cho Apps/DAB sau khi dọn App cũ).

Giữ file này ở mức trạng thái, quyết định, blocker và liên kết kết quả; không chép log chạy hoặc handoff vào kế hoạch.
