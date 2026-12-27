# ERD Data Warehouse (schema `dw`)

Star schema dengan dua tabel fakta dan lima dimensi. `dim_location → dim_state` adalah cabang snowflake.
DDL lengkap ada di [`../sql/dw_schema.sql`](../sql/dw_schema.sql), dan arti setiap kolom ada di
[`DATA_DICTIONARY.md`](DATA_DICTIONARY.md).

![ERD data warehouse](erd_dw.png)

## Relasi

| Dari (foreign key) | Ke (primary key) |
|---|---|
| `fact_weather_event.date_key` | `dim_date.date_key` |
| `fact_weather_event.location_key` | `dim_location.location_key` |
| `fact_weather_event.event_type_key` | `dim_event_type.event_type_key` |
| `fact_weather_event.severity_key` | `dim_severity.severity_key` |
| `fact_nws_alert.date_key` | `dim_date.date_key` |
| `fact_nws_alert.state_key` | `dim_state.state_key` |
| `fact_nws_alert.event_type_key` | `dim_event_type.event_type_key` |
| `fact_nws_alert.severity_key` | `dim_severity.severity_key` |
| `dim_location.state_key` | `dim_state.state_key` |

## Alasan desain

- **Dua tabel fakta** karena butirannya berbeda: satu event historis di satu stasiun, dan satu peringatan NWS untuk
  satu area. Keduanya memakai dimensi tanggal, tipe, dan severity yang sama.
- **`dim_state` dipisah dari `dim_location`** karena alert NWS hanya punya kode negara bagian atau zona laut, tanpa
  stasiun bandara.
- **Surrogate key** dipakai di semua dimensi. Tabel fakta memakai ID asli dari sumber (`event_id`, `alert_id`).
