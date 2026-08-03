-- +goose Up
-- baseline:1:1 复刻 GORM AutoMigrate 在 sqlite 的建表产物(见 migrate_test.go schema-parity 守门)。
-- 幂等接管:既有 AutoMigrate 库的表已存在 → CREATE TABLE/INDEX IF NOT EXISTS 静默跳过;
--          全新库 → 正常建表。两条路径在此汇合,无需版本表戏法。
-- 注意:`enabled` 刻意无 DEFAULT(domain/job.go:46:Create 走 RETURNING 回写防零值覆盖),不可补 DEFAULT。

CREATE TABLE IF NOT EXISTS `admin_user` (`id` integer PRIMARY KEY AUTOINCREMENT,`username` varchar(128) NOT NULL,`password` varchar(128) NOT NULL,`created_at` datetime,`updated_at` datetime);

CREATE TABLE IF NOT EXISTS `app` (`id` integer PRIMARY KEY AUTOINCREMENT,`app_name` varchar(128) NOT NULL,`password` varchar(128),`status` integer DEFAULT 1,`created_at` datetime,`updated_at` datetime);

CREATE TABLE IF NOT EXISTS `instance_callback` (`id` integer PRIMARY KEY AUTOINCREMENT,`instance_id` integer,`job_id` integer,`app_id` integer,`root_instance_id` integer,`trigger_type` varchar(16),`retry_index` integer,`event_status` varchar(16),`url` varchar(512),`payload` text,`attempt` integer DEFAULT 0,`state` varchar(8) DEFAULT "pending",`next_retry_at` datetime,`last_error` text,`created_at` datetime,`updated_at` datetime);

CREATE TABLE IF NOT EXISTS `job` (`id` integer PRIMARY KEY AUTOINCREMENT,`app_id` integer NOT NULL,`name` varchar(128) NOT NULL,`description` text,`execute_type` varchar(16) NOT NULL DEFAULT "http",`job_params` text,`tag` varchar(128),`timeout_sec` integer DEFAULT 0,`schedule_kind` varchar(16),`schedule_expr` varchar(128),`next_run_time` datetime,`start_time` datetime,`end_time` datetime,`callback_url` varchar(512),`options` text,`max_concurrency` integer DEFAULT 1,`max_wait_seconds` integer DEFAULT 0,`retry_count` integer DEFAULT 0,`retry_interval_sec` integer DEFAULT 0,`default_priority` integer DEFAULT 0,`enabled` numeric,`from_id` varchar(64) NOT NULL,`from_type` varchar(32) NOT NULL DEFAULT "SELF",`created_at` datetime,`updated_at` datetime);

CREATE TABLE IF NOT EXISTS `job_instance` (`id` integer PRIMARY KEY AUTOINCREMENT,`job_id` integer NOT NULL,`app_id` integer NOT NULL,`status` varchar(16) DEFAULT "queued",`trigger_type` varchar(16),`priority` integer DEFAULT 0,`retry_index` integer DEFAULT 0,`root_instance_id` integer DEFAULT 0,`job_instance_params` text,`tag` varchar(128),`worker_address` varchar(128),`http_status` integer,`response_body` text,`result` text,`next_retry_time` datetime,`trigger_time` datetime,`start_time` datetime,`end_time` datetime,`duration_ms` integer,`created_at` datetime,`updated_at` datetime);

CREATE UNIQUE INDEX IF NOT EXISTS `idx_admin_user_username` ON `admin_user`(`username`);
CREATE UNIQUE INDEX IF NOT EXISTS `idx_app_app_name` ON `app`(`app_name`);
CREATE INDEX IF NOT EXISTS `idx_app_job` ON `job`(`app_id`);
CREATE INDEX IF NOT EXISTS `idx_cb_due` ON `instance_callback`(`state`,`next_retry_at`);
CREATE INDEX IF NOT EXISTS `idx_cb_instance` ON `instance_callback`(`instance_id`);
CREATE INDEX IF NOT EXISTS `idx_cb_purge` ON `instance_callback`(`state`,`updated_at`);
CREATE INDEX IF NOT EXISTS `idx_instance_callback_app_id` ON `instance_callback`(`app_id`);
CREATE INDEX IF NOT EXISTS `idx_instance_callback_job_id` ON `instance_callback`(`job_id`);
CREATE INDEX IF NOT EXISTS `idx_job_end_time` ON `job`(`end_time`);
CREATE UNIQUE INDEX IF NOT EXISTS `idx_job_from` ON `job`(`app_id`,`from_id`,`from_type`);
CREATE INDEX IF NOT EXISTS `idx_job_instance_app_id` ON `job_instance`(`app_id`);
CREATE INDEX IF NOT EXISTS `idx_job_instance_job_id` ON `job_instance`(`job_id`);
CREATE INDEX IF NOT EXISTS `idx_job_instance_next_retry_time` ON `job_instance`(`next_retry_time`);
CREATE INDEX IF NOT EXISTS `idx_job_instance_root_instance_id` ON `job_instance`(`root_instance_id`);
CREATE INDEX IF NOT EXISTS `idx_job_instance_status` ON `job_instance`(`status`);
CREATE INDEX IF NOT EXISTS `idx_job_next_run_time` ON `job`(`next_run_time`);
CREATE INDEX IF NOT EXISTS `idx_job_start_time` ON `job`(`start_time`);
