# Source: logistics partner returns files

Daily CSV files of product returns, dropped by a logistics partner into our data lake.

| Item | Value |
| --- | --- |
| Location | ADLS Gen2 account `stecomlandingbp`, container `landing`, folder `returns/` |
| File naming | `returns_YYYY-MM-DD.csv`, one file per day |
| Format | CSV, comma separated, header row, UTF-8 |
| Access | Microsoft Entra ID with Storage Blob Data roles (no account keys); Fabric will get Reader only |
| Load type | Incremental by file: load each new daily file once |
| Landing zone | Copied into `lh_bronze/Files/returns/` (copy, not shortcut, because the partner may delete or overwrite files) |

## Columns

| Column | Type | Notes |
| --- | --- | --- |
| return_id | integer | Unique per return |
| order_item_id | integer | Links to `shop.order_items` in the SQL source |
| return_date | date | ISO format YYYY-MM-DD |
| quantity_returned | integer | Must not exceed the ordered quantity |
| reason | text | damaged, wrong_size, not_as_described, changed_mind, late_delivery |
| item_condition | text | new, opened, damaged |
| refund_method | text | Added without notice from 2026-12-13 (schema drift) |

No refund amount is sent: it is calculated in silver from `order_items.unit_price`.

## Known issues to handle in silver

- Duplicates: the partner can re-send a return in a later file (return 5006 appears on 11 and 12 Dec).
- Orphans: a return can point to an order line that does not exist (return 5025, order_item_id 9999).
- Schema drift: new columns can appear without notice (`refund_method` from 13 Dec).
