-- Keep one lazy aggregate expression above matched reason rows.
WITH matched_reason AS MATERIALIZED (
    SELECT (
        SELECT ARRAY[CASE WHEN n1 > 3672 THEN price1 ELSE profit1 END,
                   CASE WHEN n2 > 3392 THEN price2 ELSE profit2 END,
                   CASE WHEN n3 > 32784 THEN price3 ELSE profit3 END,
                   CASE WHEN n4 > 26032 THEN price4 ELSE profit4 END,
                   CASE WHEN n5 > 23982 THEN price5 ELSE profit5 END]
        FROM (
    SELECT count(*) FILTER (WHERE ss_quantity BETWEEN 1 AND 20) AS n1,
           avg(ss_ext_list_price) FILTER (WHERE ss_quantity BETWEEN 1 AND 20) AS price1,
           avg(ss_net_profit) FILTER (WHERE ss_quantity BETWEEN 1 AND 20) AS profit1,
           count(*) FILTER (WHERE ss_quantity BETWEEN 21 AND 40) AS n2,
           avg(ss_ext_list_price) FILTER (WHERE ss_quantity BETWEEN 21 AND 40) AS price2,
           avg(ss_net_profit) FILTER (WHERE ss_quantity BETWEEN 21 AND 40) AS profit2,
           count(*) FILTER (WHERE ss_quantity BETWEEN 41 AND 60) AS n3,
           avg(ss_ext_list_price) FILTER (WHERE ss_quantity BETWEEN 41 AND 60) AS price3,
           avg(ss_net_profit) FILTER (WHERE ss_quantity BETWEEN 41 AND 60) AS profit3,
           count(*) FILTER (WHERE ss_quantity BETWEEN 61 AND 80) AS n4,
           avg(ss_ext_list_price) FILTER (WHERE ss_quantity BETWEEN 61 AND 80) AS price4,
           avg(ss_net_profit) FILTER (WHERE ss_quantity BETWEEN 61 AND 80) AS profit4,
           count(*) FILTER (WHERE ss_quantity BETWEEN 81 AND 100) AS n5,
           avg(ss_ext_list_price) FILTER (WHERE ss_quantity BETWEEN 81 AND 100) AS price5,
           avg(ss_net_profit) FILTER (WHERE ss_quantity BETWEEN 81 AND 100) AS profit5
    FROM store_sales
        ) AS q9_totals
    ) AS buckets
    FROM reason
    WHERE r_reason_sk = 1
)
SELECT buckets[1] AS bucket1, buckets[2] AS bucket2, buckets[3] AS bucket3, buckets[4] AS bucket4, buckets[5] AS bucket5
FROM matched_reason;
