# Metabase untuk Hugging Face Spaces (Docker SDK, gratis, URL publik).
# Pengaturan Metabase (akun, koneksi, dashboard) disimpan di database "metabase" pada Supabase,
# sehingga tidak hilang saat Space restart/tidur. Kredensial diisi lewat Settings > Secrets di Space:
#   MB_DB_HOST, MB_DB_USER, MB_DB_PASS, MB_ENCRYPTION_SECRET_KEY
FROM metabase/metabase:v0.65.4.5

ENV MB_JETTY_PORT=7860 \
    MB_JETTY_HOST=0.0.0.0 \
    MB_DB_TYPE=postgres \
    MB_DB_DBNAME=metabase \
    MB_DB_PORT=5432 \
    MB_PLUGINS_DIR=/tmp/plugins \
    MB_ANON_TRACKING_ENABLED=false \
    MB_CHECK_FOR_UPDATES=false \
    MB_APPLICATION_DB_MAX_CONNECTION_POOL_SIZE=5 \
    MB_JDBC_DATA_WAREHOUSE_MAX_CONNECTION_POOL_SIZE=6 \
    JAVA_TIMEZONE=UTC \
    JAVA_OPTS="-Xmx2g"

EXPOSE 7860
