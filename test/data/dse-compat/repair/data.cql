-- Copyright IBM Corp.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
-- http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

CREATE KEYSPACE g WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};
CREATE TYPE g.u (a int, b text);
CREATE TABLE g.t (k int, c int, s int static, v int, txt text, st set<int>, mp map<int, text>, fu frozen<u>, nu u, fl frozen<list<int>>, PRIMARY KEY (k, c));
CREATE TABLE g.d (k int, c int, v int, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC);
CREATE TABLE g.p (k int PRIMARY KEY, v int, w text);
CREATE TABLE g.e (k int, c int, v int, l list<int>, PRIMARY KEY (k, c));
CREATE TABLE g.n (k int, c int, n counter, PRIMARY KEY (k, c));
INSERT INTO g.t (k, c, s, v, txt, st, mp, fu, nu, fl) VALUES (1, 1, 10, 100, 'a', {1, 2}, {1: 'x', 2: 'y'}, {a: 1, b: 'q'}, {a: 2, b: 'r'}, [1, 2]) USING TIMESTAMP 1000;
INSERT INTO g.t (k, c, v) VALUES (1, 2, 200) USING TIMESTAMP 1001;
UPDATE g.t USING TIMESTAMP 1002 SET v = 300 WHERE k = 1 AND c = 3;
INSERT INTO g.t (k, s) VALUES (2, 20) USING TIMESTAMP 1003;
DELETE FROM g.t USING TIMESTAMP 1004 WHERE k = 3;
INSERT INTO g.t (k, c, v) VALUES (4, 1, 1) USING TIMESTAMP 1005;
INSERT INTO g.d (k, c, v) VALUES (1, 1, 1) USING TIMESTAMP 1000;
INSERT INTO g.d (k, c, v) VALUES (1, 2, 2) USING TIMESTAMP 1000;
INSERT INTO g.d (k, c, v) VALUES (2, 7, 7) USING TIMESTAMP 1000;
INSERT INTO g.p (k, v, w) VALUES (1, 1, 'a') USING TIMESTAMP 1000;
INSERT INTO g.e (k, c, v, l) VALUES (1, 1, 1, [1, 2, 3]) USING TIMESTAMP 1000 AND TTL 400000;
INSERT INTO g.e (k, c, v) VALUES (2, 1, 1) USING TIMESTAMP 1000;
UPDATE g.n SET n = n + 1 WHERE k = 1 AND c = 1;
UPDATE g.n SET n = n + 5 WHERE k = 1 AND c = 2;
UPDATE g.n SET n = n - 2 WHERE k = 2 AND c = 1;
-- nodetool flush g
DELETE FROM g.t USING TIMESTAMP 1006 WHERE k = 4 AND c = 1;
DELETE v FROM g.t USING TIMESTAMP 1007 WHERE k = 4 AND c = 2;
DELETE FROM g.t USING TIMESTAMP 1008 WHERE k = 5 AND c > 1 AND c < 5;
INSERT INTO g.t (k, c, v) VALUES (5, 3, 3) USING TIMESTAMP 1009;
UPDATE g.t USING TIMESTAMP 1010 SET st = {7} WHERE k = 6 AND c = 1;
UPDATE g.t USING TIMESTAMP 1011 SET mp = mp - {1} WHERE k = 1 AND c = 1;
UPDATE g.t USING TIMESTAMP 1012 SET nu.a = 5 WHERE k = 6 AND c = 2;
DELETE FROM g.t USING TIMESTAMP 900 WHERE k = 7;
INSERT INTO g.t (k, c, v) VALUES (7, 1, 1) USING TIMESTAMP 1013;
DELETE s FROM g.t USING TIMESTAMP 1014 WHERE k = 2;
INSERT INTO g.t (k, c, v) VALUES (2, 1, 1) USING TIMESTAMP 1015;
DELETE FROM g.d USING TIMESTAMP 1001 WHERE k = 1 AND c >= 5;
DELETE FROM g.d USING TIMESTAMP 1002 WHERE k = 2 AND c = 7;
UPDATE g.p USING TIMESTAMP 1001 SET w = 'b' WHERE k = 2;
DELETE w FROM g.p USING TIMESTAMP 1002 WHERE k = 1;
INSERT INTO g.p (k, v) VALUES (3, 3) USING TIMESTAMP 1003;
UPDATE g.e USING TIMESTAMP 1001 SET l = l + [4] WHERE k = 1 AND c = 1;
UPDATE g.e USING TTL 300000 AND TIMESTAMP 1002 SET v = 2 WHERE k = 2 AND c = 1;
UPDATE g.n SET n = n + 3 WHERE k = 1 AND c = 1;
DELETE FROM g.n WHERE k = 2 AND c = 1;
-- nodetool flush g
ALTER TYPE g.u ADD c int;
INSERT INTO g.t (k, c, fu) VALUES (8, 1, {a: 1, b: 'z', c: 3}) USING TIMESTAMP 1016;
-- the validation of a full repair flushes the memtable
