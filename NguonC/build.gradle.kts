// Số phiên bản của plugin: mỗi lần sửa code phải tăng lên (2, 3, 4...) thì app mới báo cập nhật
version = 18

android {
    namespace = "com.nguonc"
}

cloudstream {
    description = "Nguồn C (phim.nguonc.com): phim lẻ, phim bộ, hoạt hình, Vietsub và Thuyết minh"
    authors = listOf("Hau")

    // 0: Hỏng, 1: Bình thường, 2: Chậm, 3: Beta
    status = 1

    tvTypes = listOf("Movie", "TvSeries", "Anime", "AsianDrama")

    language = "vi"

    iconUrl = "https://www.google.com/s2/favicons?domain=phim.nguonc.com&sz=128"
}
