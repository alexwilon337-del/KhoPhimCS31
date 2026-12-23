# AGENTS.md — KhoPhimCS31

Quy tắc làm việc cho AI coding agent trong repository **KhoPhimCS31** (repo plugin [Cloudstream3](https://github.com/recloudstream) bằng Kotlin / Gradle).

## Cấu trúc dự án

- **Plugin modules** (tự động nạp trong `settings.gradle.kts` nếu có `build.gradle.kts`):
  - `KKAnime/` — `com.kkanime`
  - `NguonC/` — `com.nguonc`
  - `XiaoPhim/` — `com.xiaophim`
  - `YanHH3D/` — `com.yanhh3d`
- **Mã dùng chung**: `common/src/main/kotlin/com/khophim/common/` (được gắn vào `sourceSets.main` của mọi subproject trong `build.gradle.kts`):
  - `DohDns.kt`, `EpisodeProgressHelper.kt`, `HlsStreamProxy.kt`, `ProviderShared.kt`, `TmdbCreditsHelper.kt`
- **Cấu hình repo**:
  - `domains.json` — domain hiện tại của các provider
  - `repo.json` — manifest repo Cloudstream3 trỏ tới nhánh `builds`

## Build & kiểm thử

- Môi trường CI (`.github/workflows/build.yml`): Ubuntu 24.04, JDK 17 (`temurin`), Android `platform-tools`, Gradle target JVM 11 (`minSdk = 21`, `compileSdk = 35`).
- Build toàn bộ plugin và tạo `plugins.json`:
  ```bash
  ./gradlew make makePluginsJson --stacktrace
  ```
- Build một plugin cụ thể (ví dụ `XiaoPhim`):
  ```bash
  ./gradlew XiaoPhim:make
  ```
- Chạy `push` lên `master`/`main` (trừ file `*.md`) sẽ kích hoạt workflow build và xuất `*.cs3` + `plugins.json` lên nhánh `builds`.

## Quy tắc thay đổi code

1. **Giữ thay đổi tối thiểu, đúng phạm vi**: chỉ sửa các file liên quan trực tiếp đến yêu cầu; không tự ý sửa đổi provider khác trừ khi có thay đổi trong `common/`.
2. **Tái sử dụng mã chung**: ưu tiên kiểm tra và tái sử dụng helper trong `common/src/main/kotlin/com/khophim/common/` trước khi viết lặp lại logic DNS, proxy HLS, credits TMDB hay tiến độ tập phim.
3. **Bảo toàn domain & metadata**: cập nhật domain mới trong `domains.json` khi thay đổi nguồn phim tương ứng; không hardcode thông tin nhạy cảm hay API key.
4. **Kiểm tra trước khi commit**:
   - Quét secret bằng `gitleaks dir --redact .` hoặc `gitleaks git --redact` để tránh lộ token/key.
   - Đọc kỹ `git diff` trước khi commit/mở PR.
   - Nếu có thay đổi code Kotlin, kiểm tra build plugin liên quan (khi Android SDK & mạng JitPack khả dụng) hoặc ghi rõ nếu môi trường hiện tại không chạy được Gradle build.

## Công cụ & phạm vi

- Môi trường phát triển có sẵn: `git`, `node`, `npm`, `python3`, `uv`, `gh`, `docker`, `eslint`, `prettier`, `ruff`, `pytest`, `vitest`, `gitleaks`, `repomix`, `bd` (beads), `bru` (Bruno CLI).
- **Không sử dụng/cài đặt MCP server** trừ khi người dùng yêu cầu rõ ràng.

## Tối ưu token (luôn áp dụng)

Luôn tuân thủ quy tắc cốt lõi từ skill `token-efficiency` (chỉ gọi `lookup_skill` để xem hướng dẫn đầy đủ khi xử lý dữ liệu lớn, log dài hoặc diff phức tạp):

- Tái sử dụng bằng chứng hiện có; trước mỗi tool call chỉ lấy đúng thông tin mà bước kế tiếp cần.
- Tìm bằng tên file/`rg` giới hạn trước, rồi đọc đúng đoạn code liên quan; xem `git diff --stat` trước khi mở diff chi tiết.
- Lọc dữ liệu tại nguồn (`jq`, `cut`, `awk`) thay vì đổ toàn bộ JSON/văn bản vào ngữ cảnh.
- Dùng cờ quiet/tắt màu, lưu log dài ra file để đọc phần cần thiết và giữ nguyên exit status.
- Không đọc, sửa hay quét các file ngoài phạm vi yêu cầu; giữ nguyên lỗi và ràng buộc quan trọng.
- Gộp các lệnh độc lập chạy song song; không poll lặp lại; cân nhắc chi phí phối hợp trước khi gọi subagent.
