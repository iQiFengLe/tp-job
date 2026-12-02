-- +goose Up
-- 增量迁移: job_instance 增加进度(progress 0~100 real、progress_message)与实例级回调头(callback_headers);
-- instance_callback 增加合并后回调头快照(headers)。列追加在末尾,与 GORM AutoMigrate 列序保持一致。

ALTER TABLE `job_instance` ADD COLUMN `progress` real DEFAULT 0;
ALTER TABLE `job_instance` ADD COLUMN `progress_message` text;
ALTER TABLE `job_instance` ADD COLUMN `callback_headers` text;
ALTER TABLE `instance_callback` ADD COLUMN `headers` text;
