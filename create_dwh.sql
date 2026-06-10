CREATE TABLE dwh.user_visits (
    `date` Date,
    `action_type` LowCardinality(String),
    `placement_type` LowCardinality(String),
    `user_visit_url` String,
    `cnt_uniq_users` UInt64,
    `cnt_actions` UInt64
) ENGINE = SummingMergeTree()
ORDER BY (date, action_type, placement_type, user_visit_url);

CREATE MATERIALIZED VIEW dwh.user_visits_mv 
TO dwh.user_visits AS
SELECT
    toDate(date) as date,
    action_type,
    placement_type,
    user_visit_url,
    uniqExact(user_client_id) as cnt_uniq_users,
    count() as cnt_actions
FROM raw.site_visits
GROUP BY date, action_type, placement_type, user_visit_url;

INSERT INTO dwh.user_visits 
SELECT
    toDate(date) as date,
    action_type,
    placement_type,
    user_visit_url,
    uniqExact(user_client_id) as cnt_uniq_users,
    count() as cnt_actions
FROM raw.site_visits
GROUP BY date, action_type, placement_type, user_visit_url;

CREATE TABLE dwh.item_payments (
    `date` Date,
    `item` LowCardinality(String),
    `status` LowCardinality(String),
    `total_amount` Float32,
    `total_quantity` UInt32,
    `total_discount` Float32,
    `cnt_uniq_users` UInt64,
    `cnt_statuses` UInt64
) ENGINE = SummingMergeTree()
ORDER BY (date, item, status);

CREATE MATERIALIZED VIEW dwh.item_payments_mv TO dwh.item_payments AS
SELECT
    toDate(date) AS date,
    item,
    status,
    sum(amount) AS total_amount,
    sum(quantity) AS total_quantity,
    sum(price*quantity) - sum(amount) AS total_discount,
    uniqExact(user_client_id) AS cnt_uniq_users,
    count() AS cnt_statuses
FROM raw.user_payments
GROUP BY date, item, status;

INSERT INTO dwh.item_payments 
SELECT
       toDate(date) AS date,
       item,
       status,
       sum(amount) AS total_amount,
       sum(quantity) AS total_quantity,
       sum(price*quantity) - sum(amount) AS total_discount,
       uniqExact(user_client_id) AS cnt_uniq_users,
       count(user_client_id) AS cnt_statuses
FROM raw.user_payments
GROUP BY date, item, status;