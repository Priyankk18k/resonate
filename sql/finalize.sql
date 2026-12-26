-- Closes dates that are complete. Runs once a day, after the finance publish.
-- Orders can change for 30 days, so the last change to day D can come at the start of D+31. Corrected item files stop
-- much earlier, on D+8. A date closes only after a run that started at or after 05:00 UTC on D+31, so a stalled
-- pipeline can never make a date final.
UPDATE ops.partition_status AS p
SET status = 'FINAL', status_reason = 'correction window closed', finalized_at = CURRENT_TIMESTAMP()
WHERE p.status = 'PROVISIONAL'
  AND TIMESTAMP_ADD(TIMESTAMP(p.partition_date), INTERVAL @final_after_days * 24 + 5 HOUR)
    <= (SELECT MAX(processed_at) FROM ops.pipeline_runs)
  AND p.partition_date IN (SELECT order_date FROM curated.fact_order_lines)
  AND p.partition_date NOT IN (SELECT order_date FROM curated.fact_orders WHERE fx_status = 'missing');
