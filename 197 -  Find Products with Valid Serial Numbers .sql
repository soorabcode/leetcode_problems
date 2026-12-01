# DAY 197 
# 3465. Find Products with Valid Serial Numbers

SELECT *
FROM products
WHERE REGEXP_LIKE(description, '\\bSN[0-9]{4}-[0-9]{4}\\b')
ORDER BY product_id;
