-- 1. Создание базы и очистка окружения
CREATE DATABASE IF NOT EXISTS de_lab;
USE de_lab;

DROP TABLE IF EXISTS user_events;
DROP TABLE IF EXISTS user_events_daily_agg;
DROP TABLE IF EXISTS mv_user_events_to_daily_agg;

-- 2. Храним 30 дней событий — лог таблица user_events.
CREATE TABLE user_events
(
	user_id UInt32,
	event_type LowCardinality(String),
	points_spent UInt32,
	event_time DateTime
)
ENGINE = MergeTree
PARTITION BY toDate(event_time)
ORDER BY
(event_time,
user_id,
event_type)
TTL event_time + INTERVAL 30 DAY
DELETE;

-- 3. Храним 180 дней агрегатов: уникальные пользователи, сумма баллов, количество действий.
CREATE TABLE user_events_daily_agg
(
	event_date Date,
	event_type LowCardinality(String),
	uniq_users_state AggregateFunction(uniqHLL12, UInt32),
	sum_points_state AggregateFunction(sum, UInt32),
	actions_count_state AggregateFunction(count)
)
ENGINE = AggregatingMergeTree
PARTITION BY event_date
ORDER BY
(event_date,
event_type)
TTL toDateTime(event_date) + INTERVAL 180 DAY
DELETE;

-- 4. MV слушает вставки в user_events и пишет состояния в агрегирующую таблицу.
CREATE MATERIALIZED VIEW mv_user_events_daily_agg
TO user_events_daily_agg
AS
SELECT
	toDate(event_time) AS event_date,
	event_type,
	uniqHLL12State(user_id) AS uniq_users_state,
	sumState(points_spent) AS sum_points_state,
	countState() AS actions_count_state
FROM
	user_events
GROUP BY
	event_date,
	event_type;

-- 5. Тестовые данные
INSERT
	INTO
	user_events
VALUES
(1,
'login',
0,
now() - INTERVAL 10 DAY),
(2,
'signup',
0,
now() - INTERVAL 10 DAY),
(3,
'login',
0,
now() - INTERVAL 10 DAY),
(1,
'login',
0,
now() - INTERVAL 7 DAY),
(2,
'login',
0,
now() - INTERVAL 7 DAY),
(3,
'purchase',
30,
now() - INTERVAL 7 DAY),
(1,
'purchase',
50,
now() - INTERVAL 5 DAY),
(2,
'logout',
0,
now() - INTERVAL 5 DAY),
(4,
'login',
0,
now() - INTERVAL 5 DAY),
(1,
'login',
0,
now() - INTERVAL 3 DAY),
(3,
'purchase',
70,
now() - INTERVAL 3 DAY),
(5,
'signup',
0,
now() - INTERVAL 3 DAY),
(2,
'purchase',
20,
now() - INTERVAL 1 DAY),
(4,
'logout',
0,
now() - INTERVAL 1 DAY),
(5,
'login',
0,
now() - INTERVAL 1 DAY),
(1,
'purchase',
25,
now()),
(2,
'login',
0,
now()),
(3,
'logout',
0,
now()),
(6,
'signup',
0,
now()),
(6,
'purchase',
100,
now());

-- 6. Читаем витрину, объединяя состояния. Это быстрый OLAP-запрос.
SELECT
	event_date,
	event_type,
	uniqHLL12Merge(uniq_users_state) AS unique_users,
	sumMerge(sum_points_state) AS total_spent,
	countMerge(actions_count_state) AS total_actions
FROM
	user_events_daily_agg
GROUP BY
	event_date,
	event_type
ORDER BY
	event_date,
	event_type;

-- 7. Показывает, сколько пользователей вернулись в течение 7 дней после первого события.
WITH
unique_users_day AS (
    SELECT toDate(event_time) AS day, user_id
    FROM user_events
    GROUP BY day, user_id
),
returned AS (
    SELECT a.day, a.user_id
    FROM unique_users_day AS a
    ANY INNER JOIN user_events AS b
        ON b.user_id = a.user_id
       AND b.event_time >= a.day + INTERVAL 1 DAY
       AND b.event_time <  a.day + INTERVAL 8 DAY
    GROUP BY a.day, a.user_id
)
SELECT
    a.day                                                        AS event_date,
    uniqExact(a.user_id)                                         AS total_users_day_0,
    uniqExactIf(a.user_id, b.user_id > 0)                        AS returned_in_7_days,
    round(returned_in_7_days / total_users_day_0 * 100, 2)       AS retention_7d_percent
FROM unique_users_day a
LEFT JOIN returned b USING (day, user_id)
GROUP BY event_date
ORDER BY event_date;

