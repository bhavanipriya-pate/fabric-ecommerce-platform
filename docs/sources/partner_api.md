# Source: partner marketplace API

Product catalog shared by a partner marketplace through a public REST API (DummyJSON, used as a stand-in).

| Item | Value |
| --- | --- |
| Base URL | https://dummyjson.com |
| Endpoint | GET /products |
| Authentication | None (a real partner API would use a key stored in Azure Key Vault) |
| Pagination | Offset: `limit` (page size) and `skip` (items to skip) |
| Page size used | 30 |
| Total records | 194 (reported in `total`) |
| Stop condition | Empty `products` list, or skip >= total |
| Load type | Full load each run: the API cannot filter by change date |
| Landing zone | `lh_bronze/Files/partner_api/products/` as raw JSON, one file per run |

## Response shape

Top level: `products` (list), `total`, `skip`, `limit`.

Nested fields per product: `reviews` (list of objects), `tags` (list), `dimensions` (object), `meta` (object with `createdAt`, `updatedAt`), `images` (list).

## Known quirks

- The response's `limit` is the number of items returned, not the number requested (last page shows `limit: 4`). Calculate the next page from your own page size.
- `meta.updatedAt` exists but cannot be used as a filter, so changes are detected in silver.
- `reviews.reviewerEmail` is personal data: mask or hash it in silver.

## Checks

- Loaded product count must equal `total`; otherwise fail the run.


## learned
- Fabric REST pagination needs a placeholder: relative URL `products?limit=30&skip={skip}` with rule `QueryParameters.{skip}` = `RANGE:0:10000:30`.
- The pagination form did not save the range values (saved only "RANGE"); set the rule in the activity JSON and check it there.
