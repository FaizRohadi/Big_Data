# Server hosting

Konfigurasi yang berjalan di server (Ubuntu, Docker Compose). Lokasi di server: `/opt/uas-bigdata`.

```
Pengunjung ──HTTPS──► Tailscale Funnel ──► 127.0.0.1:3000 (metabase) ──┐
                                                                       ├──► Supabase PostgreSQL
NWS API ──tiap 5 menit──► nws_stream ──────────────────────────────────┘
```

## Container

| Container | Image | Fungsi | Berjalan terus |
|---|---|---|---|
| `uas-bigdata-metabase-1` | dibangun dari `UAS_Big_Data/deploy/metabase-hf` | Dashboard, hanya mendengarkan di `127.0.0.1:3000` | Ya |
| `uas-bigdata-nws_stream-1` | dibangun dari `UAS_Big_Data/Dockerfile` | Streaming alert NWS ke `dw.fact_nws_alert` | Ya |
| `tailscale` | `tailscale/tailscale:v1.98.3` | Link HTTPS publik lewat Funnel | Ya |
| `prepare`, `etl` | dibangun dari `UAS_Big_Data/Dockerfile` | Menyiapkan data dan ETL batch | Tidak, sekali jalan |

## Isi folder

| File | Fungsi |
|---|---|
| `docker-compose.yml` | Salinan persis compose di `/opt/uas-bigdata` |
| `.env.example` | Template kredensial untuk server |
| `tailscale/docker-compose.yml` | Container Tailscale, disusun ulang dari `docker inspect` |
| `tailscale/serve-status.json` | Konfigurasi Funnel yang aktif (443 → 127.0.0.1:3000) |

Kode aplikasi, SQL, dan Dockerfile tidak diduplikasi di sini; semuanya ada di `../UAS_Big_Data`.

## Memasang di server

Jalankan dari root repo di server:

```bash
sudo mkdir -p /opt/uas-bigdata && sudo chown "$USER" /opt/uas-bigdata
cp -r UAS_Big_Data/. /opt/uas-bigdata/
cp server/docker-compose.yml /opt/uas-bigdata/docker-compose.yml
cp server/.env.example /opt/uas-bigdata/.env    # lalu isi kredensial
chmod 600 /opt/uas-bigdata/.env
cd /opt/uas-bigdata
docker compose up -d --build nws_stream metabase
```

Metabase memerlukan database `metabase` di Supabase (`CREATE DATABASE metabase;`). Start pertama bisa memakan
waktu sekitar 15 menit karena menyiapkan tabelnya.

Mengaktifkan link publik:

```bash
docker compose -f server/tailscale/docker-compose.yml up -d
docker exec -it tailscale tailscale up
docker exec tailscale tailscale funnel --bg 3000
```

## Mengecek kondisi

```bash
docker ps
docker logs --tail 5 uas-bigdata-nws_stream-1
curl http://127.0.0.1:3000/api/health
docker exec tailscale tailscale funnel status
```

## Catatan

- **Koneksi Supabase terbatas 15.** Pool Metabase dibatasi 5 (pengaturan) dan 6 (warehouse) agar tersisa untuk streaming.
- **Jalankan `nws_stream` di satu tempat saja**, karena semua instance menulis ke database yang sama.
- **`docker compose run --rm etl` mengosongkan schema `dw`**, termasuk riwayat alert NWS.
- Dashboard dan akun Metabase disimpan di database `metabase` di Supabase, bukan di folder ini.
