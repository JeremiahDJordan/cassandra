SELECT id, score() AS relevance FROM products ORDER BY description BM25 OF 'running shoe' LIMIT 10;
SELECT id, score() FROM products ORDER BY embedding ANN OF [0.1, 0.2, 0.3] LIMIT 10;
