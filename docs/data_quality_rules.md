# Data quality rules

All rules applied when building the silver layer (`lh_silver`).

**Actions**
- **Quarantine**: the row is kept in the table's `_quarantine` table with a `reason` and `quarantined_at`; it is not used downstream.
- **Standardize**: the value is fixed in a safe, meaning-preserving way (trim, case, hashing).
- **Remove**: exact duplicates only; nothing is lost.
- **Fail run**: an `assert` stops the notebook, so the pipeline fails visibly instead of writing wrong data.

Business values are never guessed: a quantity of -1 is quarantined, not changed to 1.

## Rules

| # | Table | Rule | Action | Reason code |
|---|---|---|---|---|
| 1 | sql_shop.customers | Same `customer_id` + `updated_at` only once | Remove | – |
| 2 | sql_shop.customers | City must not be null or empty | Quarantine | `missing_city` |
| 3 | sql_shop.customers | Names trimmed, email lower-case, city and country initcap | Standardize | – |
| 4 | sql_shop.customers | Exactly one current version per customer (`is_current`) | Built in | – |
| 5 | sql_shop.orders | Keep only the latest version per order | Remove | – |
| 6 | sql_shop.orders | Status and payment method trimmed, lower-case | Standardize | – |
| 7 | sql_shop.orders | Customer must exist (checked against bronze) | Quarantine | `unknown_customer` |
| 8 | sql_shop.order_items | Same `order_item_id` only once | Remove | – |
| 9 | sql_shop.order_items | Quantity not null and greater than 0 | Quarantine | `invalid_quantity` |
| 10 | sql_shop.order_items | Order must exist (checked against bronze) | Quarantine | `unknown_order` |
| 11 | sql_shop.order_items | Product must exist (checked against bronze) | Quarantine | `unknown_product` |
| 12 | sql_shop.products | Same `product_id` + `updated_at` only once | Remove | – |
| 13 | sql_shop.products | Unit price not null and greater than 0 | Quarantine | `invalid_price` |
| 14 | sql_shop.products | Product name not empty | Quarantine | `missing_name` |
| 15 | sql_shop.products | Name trimmed, category initcap | Standardize | – |
| 16 | partner_api.products | Only the latest API snapshot is read | Built in | – |
| 17 | partner_api.products | Price not null and greater than 0 | Quarantine | `invalid_price` |
| 18 | partner_api.products | Title not empty | Quarantine | `missing_title` |
| 19 | partner_api.product_reviews | Reviewer email hashed (sha2 after lower/trim); reviewer name never selected | Standardize (privacy) | – |
| 20 | partner_api.product_reviews | No column name containing "email" or "name" | Fail run | – |
| 21 | Every silver table | Silver rows + quarantine rows = deduplicated bronze rows | Fail run | – |
| 22 | partner_api.product_reviews | Review rows = sum of review array sizes in the snapshot | Fail run | – |

## Planned

| # | Table | Rule | Action | Reason code |
|---|---|---|---|---|
| 23 | Gold | Total revenue equals the silver control total | Fail run | – |
| 24 | returns | Same `return_id` only once across files | Remove | – |
| 25 | returns | Order item must exist | Quarantine | `unknown_order_item` |
| 26 | returns | Returned quantity > 0 and not more than the ordered quantity | Quarantine | `invalid_return_quantity` |
| 27 | returns | `refund_method` may be missing in files before 13 Dec (schema drift) | Built in | – |

## Why existence checks use bronze, not silver

Customers 17 and 133 are quarantined for a missing city, but they exist. Checking orders against silver
customers would wrongly quarantine their 12 valid orders. Each rule checks one thing, so one data
quality issue cannot spread into another table.
