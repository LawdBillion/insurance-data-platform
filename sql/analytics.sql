-- Portable SQL (PostgreSQL + SQLite) over the warehouse. Run: ins sql
-- name: row counts
SELECT (SELECT COUNT(*) FROM dim_customer WHERE valid_to IS NULL) AS customers_current, (SELECT COUNT(*) FROM dim_customer) AS customer_versions,
       (SELECT COUNT(*) FROM dim_policy) AS policies, (SELECT COUNT(*) FROM fact_premium_payment) AS payments, (SELECT COUNT(*) FROM fact_claim) AS claims;

-- name: customers with history (SCD2)
SELECT customer_id, province, valid_from, valid_to, is_current FROM dim_customer
WHERE customer_id IN (SELECT customer_id FROM dim_customer GROUP BY customer_id HAVING COUNT(*) > 1) ORDER BY customer_id, valid_from;

-- name: premium collected by product and status
SELECT p.product, f.status, COUNT(*) AS payments, CAST(SUM(f.amount) AS NUMERIC(18,2)) AS amount
FROM fact_premium_payment f JOIN dim_policy p ON p.policy_id = f.policy_id GROUP BY p.product, f.status ORDER BY p.product, f.status;

-- name: open claims by product
SELECT p.product, COUNT(*) AS open_claims, CAST(SUM(c.reserve) AS NUMERIC(18,2)) AS outstanding_reserve
FROM fact_claim c JOIN dim_policy p ON p.policy_id = c.policy_id WHERE c.status IN ('OPEN', 'APPROVED') GROUP BY p.product ORDER BY outstanding_reserve DESC;

-- name: orphans excluded from facts
SELECT entity, missing_parent, COUNT(*) AS records FROM dq_orphans GROUP BY entity, missing_parent ORDER BY records DESC;

-- name: data-quality status by run
SELECT run_id, status, COUNT(*) AS rules FROM dq_results GROUP BY run_id, status ORDER BY run_id, status;

-- name: loss ratio by product
SELECT * FROM rpt_loss_ratio_product ORDER BY loss_ratio DESC;
