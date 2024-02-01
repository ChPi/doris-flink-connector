-- Copyright 2023 Ververica Inc.
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--   http://www.apache.org/licenses/LICENSE-2.0
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- ----------------------------------------------------------------------------------------------------------------
-- DATABASE:  inventory
-- ----------------------------------------------------------------------------------------------------------------

-- Create and populate our products using a single insert with many rows
--CREATE TABLE products (
--  id INTEGER NOT NULL AUTO_INCREMENT PRIMARY KEY,
--  name VARCHAR(255) NOT NULL DEFAULT 'flink',
--  description VARCHAR(512),
--  weight FLOAT(6)
--);
--ALTER TABLE products AUTO_INCREMENT = 101;
CREATE TABLE `m_ps_history_arrears_log`  (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `historyArrearsId` bigint NULL,
  `dealWay` varchar(16) NULL,
  `oldAvalue` decimal(10, 2) NULL,
  `newAvalue` decimal(10, 2) NULL,
  `updateReason` varchar(255) NULL,
  `createDateTime` datetime NULL,
  PRIMARY KEY (`id`)
);
