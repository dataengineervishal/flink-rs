-- Copyright 2027 The flink-rs Authors
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Workload for all-types.binlog: every column type the row decoder supports, at ordinary and edge
-- values, then an update and a delete. Synthetic data only.

SET SESSION sql_mode = '';
SET SESSION time_zone = '+00:00';
CREATE DATABASE fixture;
USE fixture;

CREATE TABLE all_types (
  id INT PRIMARY KEY,
  c_tinyint TINYINT, c_tinyint_u TINYINT UNSIGNED,
  c_smallint SMALLINT, c_smallint_u SMALLINT UNSIGNED,
  c_mediumint MEDIUMINT, c_mediumint_u MEDIUMINT UNSIGNED,
  c_int INT, c_int_u INT UNSIGNED,
  c_bigint BIGINT, c_bigint_u BIGINT UNSIGNED,
  c_float FLOAT, c_double DOUBLE,
  c_decimal DECIMAL(10,2), c_decimal_wide DECIMAL(65,30), c_decimal_int DECIMAL(18,0),
  c_year YEAR, c_date DATE,
  c_time TIME, c_time3 TIME(3), c_time6 TIME(6),
  c_datetime DATETIME, c_datetime3 DATETIME(3), c_datetime6 DATETIME(6),
  c_timestamp TIMESTAMP NULL, c_timestamp6 TIMESTAMP(6) NULL,
  c_char CHAR(10), c_char_wide CHAR(255), c_varchar VARCHAR(50), c_varchar_wide VARCHAR(1000),
  c_text TEXT, c_mediumtext MEDIUMTEXT, c_latin1 VARCHAR(20) CHARACTER SET latin1,
  c_binary BINARY(4), c_varbinary VARBINARY(20), c_blob BLOB, c_longblob LONGBLOB
);

FLUSH BINARY LOGS;

INSERT INTO all_types VALUES
  (1, 12, 200, 1234, 60000, 123456, 16000000, 1234567, 4000000000, 1234567890123, 18000000000000000000,
   1.5, 2.25, 120.50, 12345.678901234567890123456789012345, 42,
   2027, '2027-01-01',
   '10:11:12', '10:11:12.345', '10:11:12.345678',
   '2027-01-01 10:11:12', '2027-01-01 10:11:12.345', '2027-01-01 10:11:12.345678',
   '2027-01-01 10:11:12', '2027-01-01 10:11:12.345678',
   'abc', 'wide char', 'hello', REPEAT('v', 300),
   'some text', 'medium text', 'plain',
   X'01020304', X'DEADBEEF', X'00FF00', X'CAFEBABE'),
  (2, -128, 255, -32768, 65535, -8388608, 16777215, -2147483648, 4294967295,
   -9223372036854775808, 18446744073709551615,
   -3.5, -1.0e300, -99999999.99, -0.000000000000000000000000000001, -999999999999999999,
   1901, '1000-01-01',
   '-838:59:59', '-00:00:01.500', '838:59:58.999999',
   '1000-01-01 00:00:00', '9999-12-31 23:59:59.999', '9999-12-31 23:59:59.999999',
   '1970-01-01 00:00:01', '2038-01-19 03:14:07.999999',
   '', 'नमस्ते', 'it''s 😀', '',
   '', '', 'x',
   X'00000000', X'', X'', X''),
  (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
   NULL, NULL, NULL, NULL, NULL,
   NULL, NULL,
   NULL, NULL, NULL,
   NULL, NULL, NULL,
   NULL, NULL,
   NULL, NULL, NULL, NULL,
   NULL, NULL, NULL,
   NULL, NULL, NULL, NULL),
  (4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
   0, 0, 0, 0, 0,
   0, '0000-00-00',
   '00:00:00', '00:00:00.000', '00:00:00.000000',
   '0000-00-00 00:00:00', '0000-00-00 00:00:00.000', '0000-00-00 00:00:00.000000',
   '0000-00-00 00:00:00', '0000-00-00 00:00:00.000000',
   'a', 'b', 'c', 'd',
   'e', 'f', 'g',
   X'00', X'00', X'00', X'00');

UPDATE all_types SET c_int = c_int + 1, c_varchar = 'updated', c_datetime6 = '2027-06-30 23:59:59.000001',
  c_decimal = 0.01 WHERE id = 1;
DELETE FROM all_types WHERE id = 2;

FLUSH BINARY LOGS;
