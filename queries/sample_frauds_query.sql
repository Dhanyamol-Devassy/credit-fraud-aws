-- Sample 5 frauds
SELECT f.amount, f.detected_rule, f.transaction_hour, l.city, c.card_type
FROM fact_transactions f
JOIN dim_location l ON f.location_id = l.location_id
JOIN dim_card c ON f.card_id = c.card_id
WHERE f.is_fraud = true
LIMIT 5;
