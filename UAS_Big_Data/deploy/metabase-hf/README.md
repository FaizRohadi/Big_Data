---
title: Weather Monitor Metabase
emoji: 🌦️
colorFrom: yellow
colorTo: gray
sdk: docker
app_port: 7860
pinned: false
---

# Weather Monitor – Dashboard Metabase (Tugas Besar Big Data)

Dashboard analitik event cuaca Amerika Serikat 2021–2022 dan peringatan NWS live, terhubung langsung ke data
warehouse PostgreSQL (Supabase, schema `dw`, star schema hasil pipeline ETL dan ELT).

Secrets yang wajib diisi di **Settings → Variables and secrets** Space ini:

| Secret | Isi |
|---|---|
| `MB_DB_HOST` | host Session Pooler Supabase (sama dengan `DB_HOST`) |
| `MB_DB_USER` | user pooler Supabase (sama dengan `DB_USER`) |
| `MB_DB_PASS` | password database Supabase |
| `MB_ENCRYPTION_SECRET_KEY` | kunci acak untuk mengenkripsi kredensial koneksi yang disimpan Metabase |
