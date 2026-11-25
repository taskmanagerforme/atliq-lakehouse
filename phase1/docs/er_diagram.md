# Gold data model (ER diagram)

A star schema: two fact tables share three dimensions. Column names, types and keys match
`atliq_gold/models/gold/` and the tests in `schema.yml`.

```mermaid
erDiagram
    dim_customer ||--o{ fact_sales : "customer_id"
    dim_product  ||--o{ fact_sales : "product_id"
    dim_date     ||--o{ fact_sales : "order_date = date_day"
    dim_date     ||--o{ fact_web_sessions : "session_date = date_day"
    dim_customer |o..o{ fact_web_sessions : "customer_id (not tested)"

    fact_sales {
        int order_item_id PK "grain: one row per order item"
        int customer_id FK
        int product_id FK
        date order_date FK "to dim_date.date_day"
        int order_id "degenerate dimension"
        int quantity "measure"
        decimal item_price "measure"
        decimal gross_revenue "quantity x item_price"
        string status "Placed / Shipped / Delivered / Cancelled / Returned"
    }

    fact_web_sessions {
        string session_id PK "grain: one row per session"
        date session_date FK "to dim_date.date_day"
        bigint customer_id FK "can be NULL"
        timestamp session_start
        string device
        bigint events "measure"
        int reached_product_view "0 or 1"
        int reached_add_to_cart "0 or 1"
        int reached_checkout "0 or 1"
        int reached_purchase "0 or 1"
    }

    dim_customer {
        int customer_id PK "test accounts excluded"
        string customer_name
        string city
        date signup_date
        timestamp signup_cohort "first day of signup month"
        date first_order_date "new vs returning"
    }

    dim_product {
        int product_id PK
        string product_name
        string category
        decimal unit_price
        decimal supplier_cost "latest price from the supplier CSV"
        decimal unit_margin "unit_price - supplier_cost"
    }

    dim_date {
        date date_day PK "facts join on this"
        int date_key "yyyyMMdd, not used in joins"
        int year
        int quarter
        int month
        string month_name
        string year_month
        int day_of_week
        string weekday_name
    }
```

## Grain

| Table | One row per | Primary key | Tested |
|---|---|---|---|
| `fact_sales` | order item | `order_item_id` | unique, not_null |
| `fact_web_sessions` | website session | `session_id` | unique, not_null |
| `dim_customer` | customer (test accounts excluded) | `customer_id` | unique, not_null |
| `dim_product` | product | `product_id` | unique, not_null |
| `dim_date` | calendar day | `date_day` | unique, not_null |

## Relationships

| From | To | Cardinality | dbt `relationships` test |
|---|---|---|---|
| `fact_sales.customer_id` | `dim_customer.customer_id` | many to one | yes |
| `fact_sales.product_id` | `dim_product.product_id` | many to one | yes |
| `fact_sales.order_date` | `dim_date.date_day` | many to one | yes |
| `fact_web_sessions.session_date` | `dim_date.date_day` | many to one | yes |
| `fact_web_sessions.customer_id` | `dim_customer.customer_id` | many to zero-or-one | **no** (dotted line) |

Unity Catalog does not enforce these keys here. The dbt tests check them on every run, and a failed test fails the job.

## Design notes

- **`date_day` is the key of `dim_date`, not `date_key`.** Both facts hold a real `DATE`, and every join and test uses `date_day`.
- **`order_id` is a degenerate dimension.** There is no order dimension; it only groups items from the same order.
- **The web sessions to customer link is optional.** Some sessions have no logged-in customer, so `customer_id` can be NULL.
- **The two facts never join to each other.** They have different grains, so they meet only through `dim_date` and `dim_customer`.
- **Why a star:** the source needs orders, order items, products and customers joined for almost any question.
  Here each question is one fact plus one join per dimension.
