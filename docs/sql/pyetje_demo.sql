-- Pyetje demonstruese (punojnë në PostgreSQL dhe SQLite).
-- PostgreSQL në Docker:  docker compose exec postgres psql -U rentks -d rentks
-- SQLite lokal:          .venv\Scripts\python.exe -c "import sqlite3;..."  ose DB Browser for SQLite

-- 1. Çmimi mesatar dhe €/m² sipas qytetit (JOIN + agregim)
SELECT c.name AS qyteti, COUNT(*) AS shpallje,
       ROUND(AVG(l.price_eur), 2) AS qiraja_mesatare,
       ROUND(AVG(l.price_eur / l.area_m2), 2) AS euro_per_m2
FROM listings l
JOIN neighborhoods n ON n.id = l.neighborhood_id
JOIN cities c ON c.id = n.city_id
GROUP BY c.name
ORDER BY euro_per_m2 DESC;

-- 2. Top 5 lagjet më të shtrenjta në Prishtinë (min. 30 shpallje)
SELECT n.name AS lagjja, COUNT(*) AS shpallje, ROUND(AVG(l.price_eur / l.area_m2), 2) AS euro_per_m2
FROM listings l
JOIN neighborhoods n ON n.id = l.neighborhood_id
JOIN cities c ON c.id = n.city_id
WHERE c.name = 'Prishtinë'
GROUP BY n.name
HAVING COUNT(*) >= 30
ORDER BY euro_per_m2 DESC
LIMIT 5;

-- 3. Trendi mujor nga rezultatet e Spark-ut
SELECT c.name, s.month, s.listings_count, s.median_price, s.avg_price_m2
FROM city_month_stats s JOIN cities c ON c.id = s.city_id
WHERE c.name = 'Prizren'
ORDER BY s.month;

-- 4. Kontrolli i dublikatave (duhet të kthejë 0 rreshta - garantohet nga UNIQUE)
SELECT source_id, external_id, COUNT(*) FROM listings
GROUP BY source_id, external_id HAVING COUNT(*) > 1;

-- 5. Cilësia e të dhënave: arsyet e refuzimit
SELECT origin, reason, COUNT(*) AS rekorde
FROM rejected_records GROUP BY origin, reason ORDER BY rekorde DESC;

-- 6. Historiku i ekzekutimeve të procesimit
SELECT id, kind, status, duration_ms, rows_read, rows_valid, rows_rejected, rows_duplicate, rows_inserted
FROM etl_runs ORDER BY id DESC;

-- 7. Plani i ekzekutimit (përdor indeksin ix_listings_neighborhood_date)
--    PostgreSQL: EXPLAIN ANALYZE ... | SQLite: EXPLAIN QUERY PLAN ...
EXPLAIN QUERY PLAN
SELECT n.name, AVG(l.price_eur)
FROM listings l JOIN neighborhoods n ON n.id = l.neighborhood_id
WHERE l.neighborhood_id = 1 AND l.published_date >= '2025-01-01'
GROUP BY n.name;

-- 8. Integriteti: kjo DUHET të dështojë (CHECK ck_price)
-- INSERT INTO listings (source_id, external_id, neighborhood_id, area_m2, rooms, furnished, price_eur, published_date)
-- VALUES (1, 'TEST-NEG', 1, 50, 2, true, -100, '2025-01-01');
