// 前端类型,与后端 internal/protocol/own 的 dto.go / auth.go JSON 形状对齐。

export interface ApiBody<T> {
  code: number;
  msg: string;
  data: T;
}

// 列表响应:新 /api 只回 {list, total};分页 page/size 由前端本地维护(请求时作为 query 发出)。
export interface PageResult<T> {
  list: T[];
  total: number;
}

// ===== 鉴权 =====

export type Role = 'admin' | 'app';

export interface LoginReq {
  ident: string;
  password: string;
}

export interface LoginResp {
  token: string;
  role: Role;
  username: string;
  app_id?: number;
  app_name?: string;
  expires_at: string;
}

export interface MeResp {
  role: Role;
  username: string;
  app_id?: number;
  app_name?: string;
}

// ===== 账户(管理员自助改名/改密) =====

export interface AccountProfile {
  id: number;
  username: string;
}

export interface AccountUpdateProfileReq {
  username: string;
}

export interface AccountChangePasswordReq {
  old_password: string;
  new_password: string;
}

// ===== App =====

export interface AppView {
  id: number;
  app_name: string;
  status: number; // 1=启用 0=禁用
  created_at: string;
  updated_at: string;
}

export interface AppCreateValues {
  app_name: string;
  password: string;
  status?: number;
}

export interface AppUpdateValues {
  app_name?: string;
  old_password?: string;
  password?: string;
  status?: number;
}

// ===== 执行器 =====

export interface ExecutorMeta {
  type: string;
  display_name: string;
  description: string;
  config_required: boolean;
  config_template: string;
}

// ===== Job =====

export type ScheduleKind = 'cron' | 'fix_rate' | 'fix_delay' | 'delay' | 'run_at' | 'api';

export interface JobView {
  id: number;
  app_id: number;
  name: string;
  description?: string;
  execute_type?: string;
  executor_config?: string;
  job_params?: string;
  tag?: string;
  timeout_sec?: number;
  schedule_kind?: ScheduleKind;
  schedule_expr?: string;
  next_run_time?: string;
  start_time?: number;
  end_time?: number;
  max_concurrency?: number;
  max_wait_seconds?: number;
  retry_count?: number;
  retry_interval_sec?: number;
  retry_jitter?: string;
  retry_max_backoff_sec?: number;
  default_priority?: number;
  callback_url?: string;
  callback_headers?: Record<string, string>;
  enabled: boolean;
  from_id?: string;
  from_type?: string;
  created_at: string;
  updated_at: string;
}

// ===== PowerJob 同步导入 =====

export interface ImportPowerJobReq {
  server_address: string;
  app_name: string;
  password?: string;
  token?: string;
  dry_run: boolean;
}

export interface ImportPowerJobItem {
  name: string;
  schedule_kind: string;
  schedule_expr: string;
  enabled: boolean;
  conflict: boolean; // true=当前 app 已有同源 job(将更新)
  error?: string;
  warning?: string; // 非致命提示,如合法 cron 已过期(将导入但不触发)
}

export interface ImportPowerJobResp {
  fetched: number;
  imported: number; // dry_run 时为"将新增"
  updated: number; // dry_run 时为"将更新"
  skipped: number;
  preview: ImportPowerJobItem[];
}

export interface JobCreateValues {
  name: string;
  description?: string;
  execute_type?: string;
  executor_config?: string;
  schedule_kind: ScheduleKind;
  schedule_expr?: string;
  job_params?: string;
  tag?: string;
  timeout_sec?: number;
  max_concurrency?: number;
  max_wait_seconds?: number;
  retry_count?: number;
  retry_interval_sec?: number;
  retry_jitter?: string;
  retry_max_backoff_sec?: number;
  default_priority?: number;
  start_time?: number;
  end_time?: number;
  callback_url?: string;
  callback_headers?: Record<string, string>;
  enabled?: boolean;
}

export type JobUpdateValues = Partial<JobCreateValues>;

// ===== Instance =====

// 9 态状态机(见 docs/design.md §4)
export type InstanceStatus =
  | 'queued'
  | 'waiting_receive'
  | 'running'
  | 'success'
  | 'failed'
  | 'timeout'
  | 'skipped'
  | 'canceled'
  | 'stopped';

export interface InstanceView {
  id: number;
  job_id: number;
  app_id: number;
  status: InstanceStatus | string;
  progress?: number;
  progress_message?: string;
  trigger_type?: string;
  schedule_kind?: string;
  priority?: number;
  retry_index?: number;
  root_instance_id?: number;
  tag?: string;
  worker_address?: string;
  job_instance_params?: string;
  result?: string;
  trigger_time: string;
  start_time?: string;
  end_time?: string;
  duration_ms?: number;
}

// ===== 日志 =====

// 实例统计:后端 GROUP BY 的窗口内状态分组计数(替代拉一批实例前端聚合——超批大小即不准)。
export interface InstanceStats {
  total: number;
  by_status: Record<string, number>;
  window_hours: number; // 统计窗口(小时,按 trigger_time;0=全量)
}

// 实例日志:按 root 聚合的原始行(worker 上报 + 调度埋点),前端原样渲染。
export interface LogResult {
  lines: string[];
  total: number;
}

// ===== Worker(在线节点,读 workerreg 内存注册表,不入库)=====

export interface WorkerView {
  worker_address: string;
  protocol: string; // http | powerjob
  tags?: string[];
  accept_not_tag_job?: boolean;
  score?: number; // 选址分(高=空闲)
  cpu_load?: number;
  cpu_processors?: number;
  jvm_max_memory?: number; // JVM 最大内存(GB,对齐 PowerJob SystemMetrics)
  jvm_used_memory?: number; // JVM 已用内存(GB)
  jvm_memory_usage?: number; // 内存使用率 0~1
  disk_total?: number; // 磁盘总量(GB)
  disk_used?: number; // 磁盘已用(GB)
  disk_usage?: number; // 磁盘使用率 0~1
  last_heartbeat: string;
}
