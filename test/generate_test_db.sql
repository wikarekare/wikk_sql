# Before rake test

CREATE DATABASE TEST;

# Create a user with a random key and update conf/random_key.json for the tests
CREATE USER 'test'@'localhost' IDENTIFIED BY 'insert-random-key';
GRANT ALL PRIVILEGES ON *.* TO 'test'@'localhost' WITH GRANT OPTION;
FLUSH PRIVILEGES;

# Create test tables
USE TEST
CREATE TABLE T1 ( id INT(11) AUTO_INCREMENT, s CHAR(32), n INT(11), PRIMARY KEY (id) );
CREATE TABLE T2 ( id INT(11) AUTO_INCREMENT, s CHAR(32), PRIMARY KEY (id) );
CREATE TABLE T3 ( id1 INT(11), id2 INT(11) );
INSERT INTO T1 (s,n) VALUES ( 'test1.1',9),('test1.2',8),('test1.3',7),('test1.4',6);
INSERT INTO T2 (s) VALUES ( 'test2.1'),('test2.2'),('test2.3'),('test2.4');
INSERT INTO T3 (id1,id2) VALUES (1,3),(2,2),(3,4),(4,1);

# Manual test to see we have created test tables

SELECT T1.id, T1.s FROM T1;
SELECT T1.id, T1.s, T2.id, T2.s
FROM T1, T2, T3
WHERE T1.id = T3.id1
AND T3.id2 = T2.id;

# Run `rake test`

# After rake test
# Clean up by removing the TEST DB
DROP DATABASE TEST;
