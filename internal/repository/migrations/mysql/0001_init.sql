-- +goose Up
-- baseline:对应 GORM AutoMigrate 在 mysql 的建表产物。索引全部内联进 CREATE TABLE IF NOT EXISTS,
-- 使既有 AutoMigrate 库接管时整条跳过(mysql 无 CREATE INDEX IF NOT EXISTS,独立建索引会在既有库
-- 报 Duplicate key)。
-- 类型映射(对齐 gorm.io/driver/mysql v1.6.0 实际产物):Go int64/int→bigint(GORM 对 reflect.Int 设
-- Size=64,Size>32 走 bigint)、int8→tinyint、bool→boolean、gorm:"type:text"→text
-- (getSchemaCustomType 原样透传 type 标签;仅裸 string 才是 longtext)、time.Time→datetime(3)。
-- `enabled` 刻意无 DEFAULT(同 sqlite 版,见 domain/job.go:46)。
-- parity 守门:TestSchemaParityMySQL 连真实 mysql(CI 经 mysql:8 service 注入
-- TP_JOB_TEST_MYSQL_DSN)对比本 baseline 与 AutoMigrate 产物的 information_schema 视图,
-- 列/索引/类型/默认值漂移即 CI 红(本地未设 DSN 时 skip,sqlite 侧由 TestSchemaParitySQLite 守门)。

CREATE TABLE IF NOT EXISTS `admin_user` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `username` varchar(128) NOT NULL,
  `password` varchar(128) NOT NULL,
  `created_at` datetime(3) NULL,
  `updated_at` datetime(3) NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `idx_admin_user_username` (`username`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `app` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `app_name` varchar(128) NOT NULL,
  `password` varchar(128),
  `status` tinyint DEFAULT 1,
  `created_at` datetime(3) NULL,
  `updated_at` datetime(3) NULL,
  PRIMARY KEY (`id`),
  UNIQUE KEY `idx_app_app_name` (`app_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `instance_callback` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `instance_id` bigint,
  `job_id` bigint,
  `app_id` bigint,
  `root_instance_id` bigint,
  `trigger_type` varchar(16),
  `retry_index` bigint,
  `event_status` varchar(16),
  `url` varchar(512),
  `payload` text,
  `attempt` bigint DEFAULT 0,
  `state` varchar(8) DEFAULT 'pending',
  `next_retry_at` datetime(3) NULL,
  `last_error` text,
  `created_at` datetime(3) NULL,
  `updated_at` datetime(3) NULL,
  PRIMARY KEY (`id`),
  KEY `idx_cb_instance` (`instance_id`),
  KEY `idx_instance_callback_job_id` (`job_id`),
  KEY `idx_instance_callback_app_id` (`app_id`),
  KEY `idx_cb_due` (`state`,`next_retry_at`),
  KEY `idx_cb_purge` (`state`,`updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `job` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `app_id` bigint NOT NULL,
  `name` varchar(128) NOT NULL,
  `description` text,
  `execute_type` varchar(16) NOT NULL DEFAULT 'http',
  `job_params` text,
  `tag` varchar(128),
  `timeout_sec` bigint DEFAULT 0,
  `schedule_kind` varchar(16),
  `schedule_expr` varchar(128),
  `next_run_time` datetime(3) NULL,
  `start_time` datetime(3) NULL,
  `end_time` datetime(3) NULL,
  `callback_url` varchar(512),
  `options` text,
  `max_concurrency` bigint DEFAULT 1,
  `max_wait_seconds` bigint DEFAULT 0,
  `retry_count` bigint DEFAULT 0,
  `retry_interval_sec` bigint DEFAULT 0,
  `default_priority` bigint DEFAULT 0,
  `enabled` boolean,
  `from_id` varchar(64) NOT NULL,
  `from_type` varchar(32) NOT NULL DEFAULT 'SELF',
  `created_at` datetime(3) NULL,
  `updated_at` datetime(3) NULL,
  PRIMARY KEY (`id`),
  KEY `idx_app_job` (`app_id`),
  UNIQUE KEY `idx_job_from` (`app_id`,`from_id`,`from_type`),
  KEY `idx_job_next_run_time` (`next_run_time`),
  KEY `idx_job_start_time` (`start_time`),
  KEY `idx_job_end_time` (`end_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS `job_instance` (
  `id` bigint NOT NULL AUTO_INCREMENT,
  `job_id` bigint NOT NULL,
  `app_id` bigint NOT NULL,
  `status` varchar(16) DEFAULT 'queued',
  `trigger_type` varchar(16),
  `priority` bigint DEFAULT 0,
  `retry_index` bigint DEFAULT 0,
  `root_instance_id` bigint DEFAULT 0,
  `job_instance_params` text,
  `tag` varchar(128),
  `worker_address` varchar(128),
  `http_status` bigint,
  `response_body` text,
  `result` text,
  `next_retry_time` datetime(3) NULL,
  `trigger_time` datetime(3) NULL,
  `start_time` datetime(3) NULL,
  `end_time` datetime(3) NULL,
  `duration_ms` bigint,
  `created_at` datetime(3) NULL,
  `updated_at` datetime(3) NULL,
  PRIMARY KEY (`id`),
  KEY `idx_job_instance_job_id` (`job_id`),
  KEY `idx_job_instance_app_id` (`app_id`),
  KEY `idx_job_instance_status` (`status`),
  KEY `idx_job_instance_root_instance_id` (`root_instance_id`),
  KEY `idx_job_instance_next_retry_time` (`next_retry_time`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
