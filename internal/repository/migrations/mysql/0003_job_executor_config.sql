-- +goose Up
-- 增量迁移: job 表新增 executor_config 列，存放各执行器独立 JSON5 配置(或加密密文)。
ALTER TABLE `job`
  ADD COLUMN `executor_config` text;
