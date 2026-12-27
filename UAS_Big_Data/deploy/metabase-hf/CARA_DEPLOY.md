# Cara deploy Metabase ke Hugging Face Spaces (gratis, URL publik)

Pengaturan Metabase disimpan di database `metabase` pada project Supabase yang sama (sudah dibuat dan sudah
di-migrasi), jadi akun, koneksi, dan dashboard tidak hilang walaupun Space tidur/restart.

## 1. Buat Space
1. Daftar/masuk di <https://huggingface.co> (gratis).
2. Klik **New → Space**.
   * Space name: mis. `weather-metabase`
   * Select the Space SDK: **Docker → Blank**
   * Space hardware: **CPU basic (free)**
   * Visibility: **Public** (agar bisa diakses dari luar)
3. Klik **Create Space**.

## 2. Isi Secrets (Settings → Variables and secrets → New secret)
Salin nilainya dari file `UAS_Big_Data/.env` di komputer (jangan dari tempat lain):

| Nama secret | Ambil dari `.env` |
|---|---|
| `MB_DB_HOST` | nilai `DB_HOST` |
| `MB_DB_USER` | nilai `DB_USER` |
| `MB_DB_PASS` | nilai `DB_PASSWORD` (tanpa tanda kutip) |
| `MB_ENCRYPTION_SECRET_KEY` | nilai `MB_ENCRYPTION_SECRET_KEY` |

## 3. Upload file
Tab **Files → Add file → Upload files**, unggah **`Dockerfile`** dan **`README.md`** dari folder ini
(`README.md` menggantikan README bawaan Space), lalu **Commit**.

Space akan build (±3–5 menit). Setelah status **Running**, URL publiknya:
`https://<username>-weather-metabase.hf.space`

## 4. Setup pertama di URL tersebut
1. Buat akun admin Metabase (email & password milikmu sendiri).
2. Di langkah **Add your data** pilih **PostgreSQL**:
   * Host: nilai `DB_HOST`, Port: `5432`, Database name: `postgres`
   * Username: nilai `DB_USER`, Password: password database
   * Aktifkan **Use a secure connection (SSL)**
   * Schemas: **Only these… → `dw`** (data warehouse ETL; schema ELT ditambahkan nanti)
3. Selesai. Beri tahu URL Space-nya; dashboard dan link publiknya dibuat dari sana.

## Catatan
* Space gratis **tidur** setelah ±48 jam tanpa pengunjung; saat dibuka lagi akan bangun sendiri (±1–2 menit).
* Jangan unggah file `.env` ke Space — semua rahasia cukup lewat **Secrets**.
