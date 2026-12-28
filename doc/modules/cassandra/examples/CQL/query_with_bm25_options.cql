SELECT * FROM products ORDER BY description BM25 OF 'red running shoe' LIMIT 10 WITH bm25_options = { 'operator': 'OR' };
SELECT * FROM products ORDER BY description BM25 OF 'red running shoe' LIMIT 10 WITH bm25_options = { 'minimum_should_match': '75%' };
