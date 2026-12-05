"""Business SQL for the Paimon dimensional, fact and aggregate layers."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Model:
    layer: str
    name: str
    batch: str
    key: tuple
    fields: str
    inputs: tuple
    select: str
    streaming: bool = True

    @property
    def columns(self):
        return dict(entry.split(":", 1) for entry in self.fields.split())

    @property
    def ref(self):
        return f"{self.layer}.{self.name}"


MODELS = {}


def model(layer, name, batch, key, fields, inputs, select, streaming=True):
    entry = Model(layer, name, batch, tuple(key.split()), fields, tuple(inputs.split()), select, streaming)
    MODELS[entry.ref] = entry


model("dim", "dim_customer", "A", "customer_id",
      "customer_id:STRING customer_unique_id:STRING zip_prefix:STRING customer_city:STRING customer_state:STRING",
      "ods.ods_customer",
      """SELECT customer_id, customer_unique_id, LPAD(TRIM(customer_zip_code_prefix), 5, '0'),
                LOWER(TRIM(customer_city)), UPPER(TRIM(customer_state))
         FROM ods.ods_customer""")

model("dim", "dim_seller", "A", "seller_id",
      "seller_id:STRING zip_prefix:STRING seller_city:STRING seller_state:STRING", "ods.ods_seller",
      """SELECT seller_id, LPAD(TRIM(seller_zip_code_prefix),5,'0'),
                LOWER(TRIM(seller_city)), UPPER(TRIM(seller_state)) FROM ods.ods_seller""")

model("dim", "dim_category", "A", "category_code",
      "category_code:STRING category_name_english:STRING", "ods.ods_category_translation",
      """SELECT LOWER(TRIM(product_category_name)), TRIM(product_category_name_english)
         FROM ods.ods_category_translation
         UNION ALL SELECT 'UNKNOWN', 'Unknown'""")

model("dim", "dim_product", "A", "product_id",
      "product_id:STRING category_code:STRING category_name_english:STRING product_weight_g:INT",
      "ods.ods_product dim.dim_category",
      """SELECT p.product_id, COALESCE(c.category_code,'UNKNOWN'),
                COALESCE(c.category_name_english,'Unknown'), p.product_weight_g
         FROM ods.ods_product p
         LEFT JOIN dim.dim_category c ON LOWER(TRIM(p.product_category_name))=c.category_code""")

model("dim", "dim_date", "A", "date_id", "date_id:DATE year_num:INT month_num:INT day_num:INT",
      "", "", streaming=False)

model("dim", "dim_geography", "C", "zip_prefix customer_state",
      "zip_prefix:STRING customer_state:STRING city:STRING latitude:DECIMAL(19,15) longitude:DECIMAL(19,15) city_count:BIGINT",
      "ods.ods_geolocation",
      """WITH normalized AS (
           SELECT DISTINCT LPAD(TRIM(geolocation_zip_code_prefix),5,'0') AS zip_prefix,
             UPPER(TRIM(geolocation_state)) AS customer_state, LOWER(TRIM(geolocation_city)) AS city,
             geolocation_lat AS latitude, geolocation_lng AS longitude
           FROM ods.ods_geolocation
           WHERE geolocation_zip_code_prefix IS NOT NULL AND geolocation_state IS NOT NULL
                  AND ABS(geolocation_lat)<=90 AND ABS(geolocation_lng)<=180)
         SELECT zip_prefix, customer_state, MIN(city),
                CAST(AVG(latitude) AS DECIMAL(19,15)), CAST(AVG(longitude) AS DECIMAL(19,15)),
                COUNT(DISTINCT city) FROM normalized GROUP BY zip_prefix, customer_state""", streaming=False)

ORDER_INVALID = """(o.customer_id IS NULL OR o.order_purchase_timestamp IS NULL OR o.order_status IS NULL
 OR o.order_status NOT IN ('created','approved','invoiced','processing','shipped','delivered','unavailable','canceled'))"""
ITEM_INVALID = """(i.price IS NULL OR i.price < 0 OR i.freight_value IS NULL OR i.freight_value < 0)"""

model("dwd", "dwd_trade_order", "A", "order_id",
      "order_id:STRING customer_id:STRING customer_unique_id:STRING customer_state:STRING order_status:STRING "
      "biz_date:DATE business_time:TIMESTAMP(3) approved_at:TIMESTAMP(3) carrier_at:TIMESTAMP(3) "
      "delivered_at:TIMESTAMP(3) estimated_at:TIMESTAMP(3)",
      "ods.ods_trade_order dim.dim_customer",
      f"""SELECT o.order_id, o.customer_id, c.customer_unique_id, COALESCE(c.customer_state,'UNKNOWN'),
                 o.order_status, CAST(o.order_purchase_timestamp AS DATE), o.order_purchase_timestamp,
                 o.order_approved_at, o.order_delivered_carrier_date, o.order_delivered_customer_date,
                 o.order_estimated_delivery_date
          FROM ods.ods_trade_order o LEFT JOIN dim.dim_customer c ON o.customer_id=c.customer_id
          WHERE NOT {ORDER_INVALID}""")

model("dwd", "dwd_trade_order_item", "A", "order_id order_item_id",
      "order_id:STRING order_item_id:INT product_id:STRING seller_id:STRING category_code:STRING "
      "customer_state:STRING order_status:STRING biz_date:DATE price:DECIMAL(18,2) freight_value:DECIMAL(18,2)",
      "ods.ods_trade_order_item dwd.dwd_trade_order dim.dim_product dim.dim_seller",
      f"""SELECT i.order_id, i.order_item_id, COALESCE(i.product_id,'UNKNOWN'),
                 COALESCE(i.seller_id,'UNKNOWN'), COALESCE(p.category_code,'UNKNOWN'), o.customer_state,
                 o.order_status, o.biz_date, i.price, i.freight_value
          FROM ods.ods_trade_order_item i JOIN dwd.dwd_trade_order o ON i.order_id=o.order_id
          LEFT JOIN dim.dim_product p ON i.product_id=p.product_id
          LEFT JOIN dim.dim_seller s ON i.seller_id=s.seller_id
          WHERE NOT {ITEM_INVALID}""")

model("quality", "quarantine_order", "A", "order_id",
      "order_id:STRING customer_id:STRING order_status:STRING business_time:TIMESTAMP(3) rule_id:STRING",
      "ods.ods_trade_order",
      f"""SELECT o.order_id,o.customer_id,o.order_status,o.order_purchase_timestamp,
                 CASE WHEN o.customer_id IS NULL THEN 'Q10'
                      WHEN o.order_purchase_timestamp IS NULL THEN 'ORDER_TIME_REQUIRED' ELSE 'Q06' END
          FROM ods.ods_trade_order o WHERE {ORDER_INVALID}""")

model("quality", "quarantine_item", "A", "order_id order_item_id",
      "order_id:STRING order_item_id:INT price:DECIMAL(18,2) freight_value:DECIMAL(18,2) rule_id:STRING",
      "ods.ods_trade_order_item",
      f"""SELECT i.order_id,i.order_item_id,i.price,i.freight_value,
                 CASE WHEN i.price IS NULL OR i.price<0 THEN 'Q04' ELSE 'Q05' END
          FROM ods.ods_trade_order_item i WHERE {ITEM_INVALID}""")

model("dwd", "dwd_trade_payment", "B", "order_id payment_sequential",
      "order_id:STRING payment_sequential:INT order_date:DATE payment_type:STRING payment_installments:INT "
      "payment_value:DECIMAL(18,2)", "ods.ods_trade_payment dwd.dwd_trade_order",
      """SELECT p.order_id,p.payment_sequential,o.biz_date,COALESCE(p.payment_type,'UNKNOWN'),
                p.payment_installments,p.payment_value
         FROM ods.ods_trade_payment p JOIN dwd.dwd_trade_order o ON p.order_id=o.order_id""")

model("dwd", "dwd_trade_logistics", "B", "order_id",
      "order_id:STRING biz_date:DATE customer_state:STRING delivery_seconds:BIGINT on_time:INT",
      "dwd.dwd_trade_order",
      """SELECT order_id,biz_date,customer_state,
                CASE WHEN carrier_at IS NOT NULL AND delivered_at>=carrier_at
                     THEN TIMESTAMPDIFF(SECOND, carrier_at, delivered_at) END,
                CASE WHEN delivered_at IS NOT NULL AND estimated_at IS NOT NULL
                     THEN CASE WHEN CAST(delivered_at AS DATE)<=CAST(estimated_at AS DATE) THEN 1 ELSE 0 END END
         FROM dwd.dwd_trade_order WHERE order_status='delivered'""")

model("dwd", "dwd_order_review", "C", "review_id order_id",
      "review_id:STRING order_id:STRING review_date:DATE review_score:INT reply_at:TIMESTAMP(3)",
      "ods.ods_review",
      """SELECT review_id,order_id,CAST(review_creation_date AS DATE),review_score,review_answer_timestamp
         FROM ods.ods_review WHERE review_creation_date IS NOT NULL AND review_score BETWEEN 1 AND 5""")

model("dws", "dws_trade_order_1d", "A", "biz_date",
      "biz_date:DATE order_count:BIGINT delivered_order_count:BIGINT canceled_order_count:BIGINT",
      "dwd.dwd_trade_order",
      """SELECT biz_date,COUNT(*),COUNT(CASE WHEN order_status='delivered' THEN 1 END),
                COUNT(CASE WHEN order_status='canceled' THEN 1 END)
         FROM dwd.dwd_trade_order GROUP BY biz_date""")

ITEM_AMOUNTS = "SUM(price),SUM(CASE WHEN order_status='delivered' THEN price ELSE CAST(0 AS DECIMAL(18,2)) END)"
AMOUNT_FIELDS = "item_amount:DECIMAL(38,2) delivered_item_amount:DECIMAL(38,2)"

model("dws", "dws_trade_amount_1d", "A", "biz_date",
      f"biz_date:DATE {AMOUNT_FIELDS} freight_amount:DECIMAL(38,2) item_line_count:BIGINT",
      "dwd.dwd_trade_order_item",
      f"SELECT biz_date,{ITEM_AMOUNTS},SUM(freight_value),COUNT(*) FROM dwd.dwd_trade_order_item GROUP BY biz_date")

for group, field in (("product", "product_id"), ("category", "category_code"), ("seller", "seller_id")):
    distinct = group == "seller"
    model("dws", f"dws_trade_{group}_1d", "A", f"biz_date {field}",
          f"biz_date:DATE {field}:STRING {AMOUNT_FIELDS} item_line_count:BIGINT"
          + (" seller_order_count:BIGINT" if distinct else ""), "dwd.dwd_trade_order_item",
          f"SELECT biz_date,{field},{ITEM_AMOUNTS},COUNT(*)" + (",COUNT(DISTINCT order_id)" if distinct else "")
          + f" FROM dwd.dwd_trade_order_item GROUP BY biz_date,{field}")

model("dws", "dws_replay_ingest_1min", "A", "scenario_id replay_minute",
      "scenario_id:STRING replay_minute:TIMESTAMP(3) replay_ingest_count:BIGINT",
      "audit.replay_event",
      """SELECT scenario_id,FLOOR(replay_time TO MINUTE),COUNT(*)
         FROM audit.replay_event WHERE source_table='orders' AND provenance='olist_source'
         GROUP BY scenario_id,FLOOR(replay_time TO MINUTE)""")

model("dws", "dws_payment_type_1d", "B", "order_date payment_type",
      "order_date:DATE payment_type:STRING payment_amount:DECIMAL(38,2) payment_record_count:BIGINT",
      "dwd.dwd_trade_payment",
      """SELECT order_date,payment_type,SUM(payment_value),COUNT(*) FROM dwd.dwd_trade_payment
         GROUP BY order_date,payment_type""")

CUSTOMER_ORDERS = """WITH items AS (SELECT order_id,SUM(price) AS amount FROM dwd.dwd_trade_order_item
                                   GROUP BY order_id)
                     SELECT {columns}
                     FROM dwd.dwd_trade_order o LEFT JOIN items i ON o.order_id=i.order_id
                     WHERE o.order_status='delivered' AND o.customer_unique_id IS NOT NULL
                     GROUP BY {group_by}"""
model("dws", "dws_customer_trade_1d", "B", "biz_date customer_unique_id",
      "biz_date:DATE customer_unique_id:STRING delivered_order_count:BIGINT delivered_item_amount:DECIMAL(38,2)",
      "dwd.dwd_trade_order dwd.dwd_trade_order_item",
      CUSTOMER_ORDERS.format(columns="o.biz_date,o.customer_unique_id,COUNT(*),SUM(COALESCE(i.amount,0))",
                             group_by="o.biz_date,o.customer_unique_id"))
model("dws", "dws_customer_lifetime", "B", "customer_unique_id",
      "customer_unique_id:STRING delivered_order_count:BIGINT delivered_item_amount:DECIMAL(38,2) last_purchase:TIMESTAMP(3)",
      "dwd.dwd_trade_order dwd.dwd_trade_order_item",
      CUSTOMER_ORDERS.format(columns="o.customer_unique_id,COUNT(*),SUM(COALESCE(i.amount,0)),MAX(o.business_time)",
                             group_by="o.customer_unique_id"))

model("dws", "dws_logistics_region_1d", "B", "biz_date customer_state",
      "biz_date:DATE customer_state:STRING delivery_seconds:BIGINT duration_samples:BIGINT on_time_count:BIGINT on_time_samples:BIGINT",
      "dwd.dwd_trade_logistics",
      """SELECT biz_date,customer_state,SUM(delivery_seconds),COUNT(delivery_seconds),
                SUM(CAST(on_time AS BIGINT)),COUNT(on_time)
         FROM dwd.dwd_trade_logistics GROUP BY biz_date,customer_state""")

model("dws", "dws_review_order_1d", "C", "review_date",
      "review_date:DATE score_sum:BIGINT review_count:BIGINT bad_review_count:BIGINT "
      + " ".join(f"score_{score}_count:BIGINT" for score in range(1, 6)), "dwd.dwd_order_review",
      "SELECT review_date,SUM(CAST(review_score AS BIGINT)),COUNT(*),COUNT(CASE WHEN review_score<=2 THEN 1 END),"
      + ",".join(f"COUNT(CASE WHEN review_score={score} THEN 1 END)" for score in range(1, 6))
      + " FROM dwd.dwd_order_review GROUP BY review_date")

model("dws", "dws_trade_region_1d", "C", "biz_date customer_state",
      f"biz_date:DATE customer_state:STRING order_count:BIGINT {AMOUNT_FIELDS}",
      "dwd.dwd_trade_order dwd.dwd_trade_order_item",
      f"""WITH o AS (SELECT biz_date,customer_state,COUNT(*) AS order_count
                     FROM dwd.dwd_trade_order GROUP BY biz_date,customer_state),
               i (biz_date,customer_state,item_amount,delivered_item_amount) AS (
                     SELECT biz_date,customer_state,{ITEM_AMOUNTS}
                     FROM dwd.dwd_trade_order_item GROUP BY biz_date,customer_state)
          SELECT o.biz_date,o.customer_state,o.order_count,COALESCE(i.item_amount,0),
                 COALESCE(i.delivered_item_amount,0)
          FROM o LEFT JOIN i ON o.biz_date=i.biz_date AND o.customer_state=i.customer_state""")
