SELECT * FROM products ORDER BY (name, description) BM25 OF 'red shoe' LIMIT 10;
SELECT * FROM products ORDER BY (name ^ 2.0, description, brand ^ 0.5) BM25 OF 'red shoe' LIMIT 10 WITH bm25_options = { 'operator': 'OR' };
