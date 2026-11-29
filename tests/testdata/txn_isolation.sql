.mode csv
.headers off
BEGIN;
CREATE TABLE journal (id INT PRIMARY KEY, amount INT NOT NULL);
INSERT INTO journal VALUES (1, 100);
SELECT id, amount FROM journal ORDER BY id;
COMMIT;
BEGIN;
UPDATE journal SET amount = 200 WHERE id = 1;
INSERT INTO journal VALUES (2, 9);
SELECT id, amount FROM journal ORDER BY id;
ROLLBACK;
SELECT id, amount FROM journal ORDER BY id;
BEGIN;
UPDATE journal SET amount = 300 WHERE id = 1;
INSERT INTO journal VALUES (1, 999);
SELECT id, amount FROM journal ORDER BY id;
COMMIT;
ROLLBACK;
SELECT id, amount FROM journal ORDER BY id;
BEGIN;
UPDATE journal SET amount = 125 WHERE id = 1;
COMMIT;
.quit
