package dservice

import (
	"errors"
	"fmt"
	"net/url"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"tp-job/internal/dispatch"
	"tp-job/internal/domain"
	"tp-job/internal/repository"
	"tp-job/internal/schedtime"
)

// JobService job 业务。
type JobService struct {
	st        *repository.Store
	sch       *dispatch.Scheduler
	executors domain.ExecutorManager
}

func NewJobService(st *repository.Store, sch *dispatch.Scheduler) *JobService {
	return &JobService{st: st, sch: sch}
}

// SetExecutors 注入插件化执行器管理器，用于校验 execute_type、校验/合并/加密 executor_config。
func (s *JobService) SetExecutors(mgr domain.ExecutorManager) {
	s.executors = mgr
}

// computeNextRun 按 job 当前调度配置推算下次执行时间;disabled 或 api 返回 nil。
// Create 与 Update 共用,确保启用/改调度后 next_run 一致地由配置驱动。
func computeNextRun(job *domain.Job) (*time.Time, error) {
	if !job.Enabled {
		return nil, nil
	}
	next, err := schedtime.NextByKind(job.ScheduleKind, job.ScheduleExpr, time.Now())
	if err != nil {
		// 已过期的合法一次性 cron(Quartz 带年份段):无未来触发是预期终态,置 nil 不触发,
		// 对齐 PowerJob(允许保存过期 job)。仅语法非法才上抛。
		if errors.Is(err, schedtime.ErrNoFutureTrigger) {
			return nil, nil
		}
		return nil, err
	}
	return next, nil
}

func normalizeLocalPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	v := t.In(time.Local)
	return &v
}

// Create 校验 + 推算 NextRunTime + 落库。
func (s *JobService) Create(job *domain.Job) error {
	// 来源标识:未带来源的视为本系统自建(填 uuid + SELF)。同步导入的 job 已预设 from,不覆盖。
	if job.FromID == "" {
		job.FromID = uuid.New().String()
	}
	if job.FromType == "" {
		job.FromType = "SELF"
	}
	job.StartTime = normalizeLocalPtr(job.StartTime)
	job.EndTime = normalizeLocalPtr(job.EndTime)
	if err := validateJob(job, s.executors); err != nil {
		return fmt.Errorf("%w: %v", ErrJobValidate, err)
	}
	if s.executors != nil {
		sealed, err := s.executors.PrepareConfig(job.ExecuteType, "", job.ExecutorConfig, false)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrJobValidate, err)
		}
		job.ExecutorConfig = sealed
	}
	next, err := computeNextRun(job)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrJobValidate, err)
	}
	job.NextRunTime = normalizeLocalPtr(next)
	// Enabled 无 DB default(见 domain.Job tag):Create 直接写入 Go 侧真实值,RETURNING 回写一致,
	// 不再需要"Create 后补 Update 修正零值覆盖"的补丁。
	if err := s.st.Job.Create(job); err != nil {
		return err
	}
	s.sch.NotifyScheduleChanged() // 新 job 可能把最近到期提前,唤醒自适应睡眠的调度循环
	return nil
}

func validateJob(j *domain.Job, executors domain.ExecutorManager) error {
	if j.Name == "" {
		return errors.New("name 不能为空")
	}
	if len(j.Name) > 128 {
		return errors.New("name 长度不能超过 128 字节")
	}
	if len(j.Tag) > 128 {
		return errors.New("tag 长度不能超过 128 字节")
	}
	if len(j.ScheduleExpr) > 128 {
		return errors.New("schedule_expr 长度不能超过 128 字节")
	}
	if len(j.CallbackURL) > 512 {
		return errors.New("callback_url 长度不能超过 512 字节")
	}
	if j.ExecuteType == "" {
		j.ExecuteType = "http"
	}
	if executors != nil {
		if !executors.Has(j.ExecuteType) {
			return fmt.Errorf("非法 execute_type: %s", j.ExecuteType)
		}
	} else if j.ExecuteType != "http" {
		return fmt.Errorf("非法 execute_type: %s", j.ExecuteType)
	}
	if j.TimeoutSec < 0 {
		return errors.New("timeout_sec 不能为负数")
	}
	if j.RetryCount < 0 {
		return errors.New("retry_count 不能为负数")
	}
	if j.RetryIntervalSec < 0 {
		return errors.New("retry_interval_sec 不能为负数")
	}
	if j.MaxConcurrency < 1 {
		j.MaxConcurrency = 1
	}
	if j.MaxWaitSeconds < 0 {
		j.MaxWaitSeconds = 0
	}
	switch j.ScheduleKind {
	case "cron", "fix_rate", "fix_delay", "delay", "run_at", "api":
	default:
		return fmt.Errorf("非法 schedule_kind: %s", j.ScheduleKind)
	}
	// 生效窗口:若都指定,起始不能晚于截止
	if j.StartTime != nil && j.EndTime != nil && j.StartTime.After(*j.EndTime) {
		return errors.New("start_time 不能晚于 end_time")
	}
	// 回调 URL(可选):必须是合法 http(s) URL
	if err := validateCallbackURL(j.CallbackURL); err != nil {
		return err
	}
	// 回调 Headers(可选,存在 Job.Options JSON 中):任务级禁止空值,归一化后写回 Options
	opts := j.ParseOptions()
	if len(opts.CallbackHeaders) > 0 {
		norm, err := domain.ValidateCallbackHeaders(opts.CallbackHeaders, false)
		if err != nil {
			return err
		}
		opts.CallbackHeaders = norm
		j.Options = opts.JSON()
	}
	// 启用 + 自动调度类型必须有合法表达式(已过期的合法一次性 cron/run_at 例外:无未来触发仍允许,next_run 置 nil)
	if j.Enabled && (j.ScheduleKind == "cron" || j.ScheduleKind == "fix_rate" ||
		j.ScheduleKind == "fix_delay" || j.ScheduleKind == "delay" || j.ScheduleKind == "run_at") {
		if _, err := schedtime.NextByKind(j.ScheduleKind, j.ScheduleExpr, time.Now()); err != nil {
			if !errors.Is(err, schedtime.ErrNoFutureTrigger) {
				return err
			}
		}
	}
	return nil
}

func validateCallbackURL(raw string) error {
	if raw == "" {
		return nil
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("callback_url 必须是合法 http(s) URL")
	}
	return nil
}

// Update 部分更新(指针字段)。无条件校验 appID 归属(防跨应用越权)与完整字段合法性;
// 调度相关字段(schedule_kind/schedule_expr/enabled/窗口)变化时重算 next_run_time。
func (s *JobService) Update(appID, id int64, fields map[string]any) error {
	if len(fields) == 0 {
		return nil
	}
	cur, err := s.Get(appID, id)
	if err != nil {
		return err
	}
	if v, ok := fields["callback_url"]; ok {
		raw, ok := v.(string)
		if !ok {
			return fmt.Errorf("%w: callback_url 类型非法", ErrJobValidate)
		}
		if err := validateCallbackURL(raw); err != nil {
			return fmt.Errorf("%w: %v", ErrJobValidate, err)
		}
	}
	if v, ok := fields["execute_type"]; ok {
		if _, ok := v.(string); !ok {
			return fmt.Errorf("%w: execute_type 类型非法", ErrJobValidate)
		}
	}
	_, hasExecCfg := fields["executor_config"]
	if hasExecCfg {
		if _, ok := fields["executor_config"].(string); !ok {
			return fmt.Errorf("%w: executor_config 类型非法", ErrJobValidate)
		}
	}
	origExecuteType := cur.ExecuteType
	if origExecuteType == "" {
		origExecuteType = "http"
	}
	origStoredConfig := cur.ExecutorConfig
	// 规范化窗口时间到 time.Local(防 SQLite 混合时区文本比较偏差)
	for _, tk := range []string{"start_time", "end_time"} {
		if v, ok := fields[tk]; ok {
			switch tv := v.(type) {
			case nil:
				fields[tk] = (*time.Time)(nil)
			case *time.Time:
				fields[tk] = normalizeLocalPtr(tv)
			case time.Time:
				lv := tv.In(time.Local)
				fields[tk] = &lv
			}
		}
	}
	// 合并待更新字段到副本做全量校验,并把 validateJob 的规范化值写回 fields
	applyJobFields(cur, fields)
	// 兼容存量/直接落库的 schedule_kind="" 旧记录:本次未修改调度字段时,校验副本视同 api(不回写 fields)。
	if !hasScheduleChange(fields) && cur.ScheduleKind == "" {
		cur.ScheduleKind = "api"
	}
	if err := validateJob(cur, s.executors); err != nil {
		return fmt.Errorf("%w: %v", ErrJobValidate, err)
	}
	if _, ok := fields["execute_type"]; ok {
		fields["execute_type"] = cur.ExecuteType
	}
	if s.executors != nil {
		sameType := cur.ExecuteType == origExecuteType
		if hasExecCfg {
			sealed, err := s.executors.PrepareConfig(cur.ExecuteType, origStoredConfig, cur.ExecutorConfig, sameType)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrJobValidate, err)
			}
			fields["executor_config"] = sealed
		} else if !sameType {
			// 切换执行器类型但未传 executor_config：按空配置校验（需配置的执行器将报错拒绝，不跨类型继承）
			sealed, err := s.executors.PrepareConfig(cur.ExecuteType, "", "", false)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrJobValidate, err)
			}
			fields["executor_config"] = sealed
		}
	}
	if _, ok := fields["max_concurrency"]; ok {
		fields["max_concurrency"] = cur.MaxConcurrency
	}
	if _, ok := fields["max_wait_seconds"]; ok {
		fields["max_wait_seconds"] = cur.MaxWaitSeconds
	}
	if hasScheduleChange(fields) {
		next, err := computeNextRun(cur)
		if err != nil {
			return fmt.Errorf("%w: %v", ErrJobValidate, err)
		}
		if next != nil {
			lv := next.In(time.Local)
			fields["next_run_time"] = lv
		} else {
			fields["next_run_time"] = nil
		}
	}
	if hasOptionsChange(fields) {
		if err := mergeJobOpts(cur, fields); err != nil {
			return fmt.Errorf("%w: %v", ErrJobValidate, err)
		}
	}
	rows, err := s.st.Job.UpdateInApp(appID, id, fields)
	if err != nil {
		return err
	}
	if rows == 0 {
		// 并发删除兜底:s.Get 之后被删则返 ErrJobNotFound(SQLite 同值更新仍返回 1,MySQL 可能返回 0;再确认存在性)
		if _, gerr := s.Get(appID, id); gerr != nil {
			return gerr
		}
	}
	// 无条件唤醒:enabled/调度字段变化会重算 next_run(可能提前最近到期);
	// 非调度字段更新也唤醒仅多一次空扫,省去按字段特判的维护成本。
	s.sch.NotifyScheduleChanged()
	return nil
}

// hasScheduleChange 判断更新是否影响调度(需重算 next_run)。含生效窗口字段:改 start_time/
// end_time 也需重算,否则窗口已变而游标仍指旧值(本期跳过/滞留)。
func hasScheduleChange(fields map[string]any) bool {
	for _, k := range []string{"schedule_kind", "schedule_expr", "enabled", "start_time", "end_time"} {
		if _, ok := fields[k]; ok {
			return true
		}
	}
	return false
}

// hasOptionsChange 判断是否含扩展选项字段(retry_jitter/retry_max_backoff_sec/callback_headers)。
// 这些项不是 DB 独立列,需在 mergeJobOpts 里合并进 Options JSON 后删除,不能直传 store.Update。
func hasOptionsChange(fields map[string]any) bool {
	_, ok1 := fields["retry_jitter"]
	_, ok2 := fields["retry_max_backoff_sec"]
	_, ok3 := fields["callback_headers"]
	return ok1 || ok2 || ok3
}

// mergeJobOpts 把 fields 里的 retry_jitter/retry_max_backoff_sec/callback_headers 合并进 cur.Options
// 后重 marshal 写入 fields["options"],并删除临时 key。部分更新语义:只改其一时其余项保留(读 cur 原值)。
func mergeJobOpts(cur *domain.Job, fields map[string]any) error {
	opts := cur.ParseOptions()
	if v, ok := fields["retry_jitter"]; ok {
		if s, ok := v.(string); ok {
			opts.RetryJitter = s
		}
		delete(fields, "retry_jitter")
	}
	if v, ok := fields["retry_max_backoff_sec"]; ok {
		opts.RetryMaxBackoffSec = toInt(v)
		delete(fields, "retry_max_backoff_sec")
	}
	if v, ok := fields["callback_headers"]; ok {
		hdrs, ok := v.(map[string]string)
		if !ok && v != nil {
			return errors.New("callback_headers 类型非法")
		}
		norm, err := domain.ValidateCallbackHeaders(hdrs, false)
		if err != nil {
			return err
		}
		opts.CallbackHeaders = norm // 空 map 返回 nil → 清空
		delete(fields, "callback_headers")
	}
	fields["options"] = opts.JSON()
	return nil
}

// applyJobFields 把 fields(db 列名→值)覆盖到 job 副本,供 Update 重算/校验读取合并后的状态。
func applyJobFields(j *domain.Job, fields map[string]any) {
	for k, v := range fields {
		switch k {
		case "name":
			if s, ok := v.(string); ok {
				j.Name = s
			}
		case "execute_type":
			if s, ok := v.(string); ok {
				j.ExecuteType = s
			}
		case "executor_config":
			if s, ok := v.(string); ok {
				j.ExecutorConfig = s
			}
		case "job_params":
			if s, ok := v.(string); ok {
				j.JobParams = s
			}
		case "tag":
			if s, ok := v.(string); ok {
				j.Tag = s
			}
		case "timeout_sec":
			j.TimeoutSec = toInt(v)
		case "schedule_kind":
			if s, ok := v.(string); ok {
				j.ScheduleKind = s
			}
		case "schedule_expr":
			if s, ok := v.(string); ok {
				j.ScheduleExpr = s
			}
		case "callback_url":
			if s, ok := v.(string); ok {
				j.CallbackURL = s
			}
		case "start_time":
			switch t := v.(type) {
			case nil:
				j.StartTime = nil
			case *time.Time:
				j.StartTime = t
			case time.Time:
				lv := t
				j.StartTime = &lv
			}
		case "end_time":
			switch t := v.(type) {
			case nil:
				j.EndTime = nil
			case *time.Time:
				j.EndTime = t
			case time.Time:
				lv := t
				j.EndTime = &lv
			}
		case "max_concurrency":
			j.MaxConcurrency = toInt(v)
		case "max_wait_seconds":
			j.MaxWaitSeconds = toInt(v)
		case "retry_count":
			j.RetryCount = toInt(v)
		case "retry_interval_sec":
			j.RetryIntervalSec = toInt(v)
		case "default_priority":
			j.DefaultPriority = toInt(v)
		case "enabled":
			if b, ok := v.(bool); ok {
				j.Enabled = b
			}
		}
	}
}

func toInt(v any) int {
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case int32:
		return int(n)
	}
	return 0
}

// Delete 删除 job 并级联清理其实例与回调记录(避免孤儿数据;实例日志文件靠 instance_retention_days 清理)。
// 同事务:job / instance / callback 三表删除原子,失败整体回滚;job 不存在返回 ErrJobNotFound。
// 删除成功后释放调度器内该 job 的在飞槽、排队项与延迟 timer,防 worker 负载计数永久泄漏。
func (s *JobService) Delete(appID, id int64) error {
	if err := s.st.DB.Transaction(func(tx *gorm.DB) error {
		res := tx.Where("app_id = ? AND id = ?", appID, id).Delete(&domain.Job{})
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return ErrJobNotFound
		}
		if err := tx.Where("job_id = ?", id).Delete(&domain.Instance{}).Error; err != nil {
			return err
		}
		return tx.Where("job_id = ?", id).Delete(&domain.Callback{}).Error
	}); err != nil {
		return err
	}
	if s.sch != nil {
		s.sch.ReleaseJobInFlight(id)
	}
	return nil
}

func (s *JobService) Get(appID, id int64) (*domain.Job, error) {
	j, err := s.st.Job.Get(appID, id)
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, ErrJobNotFound
		}
		return nil, err
	}
	return j, nil
}

// Copy 复制任务（校验归属，解密原执行器配置并在 Create 内重新校验、新 nonce 加密落盘）。
func (s *JobService) Copy(appID, id int64) (*domain.Job, error) {
	src, err := s.Get(appID, id)
	if err != nil {
		return nil, err
	}
	cp := *src
	cp.ID = 0
	cp.Name = src.Name + "-copy"
	cp.NextRunTime = nil
	cp.FromID = ""
	cp.FromType = ""
	cp.CreatedAt = time.Time{}
	cp.UpdatedAt = time.Time{}
	if s.executors != nil && src.ExecutorConfig != "" {
		plain, err := s.executors.OpenConfig(src.ExecutorConfig)
		if err != nil {
			return nil, fmt.Errorf("%w: 读取原任务执行器配置失败: %v", ErrJobValidate, err)
		}
		cp.ExecutorConfig = plain
	}
	if err := s.Create(&cp); err != nil {
		return nil, err
	}
	return &cp, nil
}

func (s *JobService) List(appID int64, page, size int) ([]domain.Job, int64, error) {
	return s.st.Job.List(appID, page, size)
}

// Trigger 手动触发:经 SubmitManual 入优先队列,受 MaxConcurrency 限制。
// 落库失败时透传 SubmitManual 的 error,供调用方据实响应,而非空报 triggered。
func (s *JobService) Trigger(appID, id int64, priority int, instanceParams, source string) error {
	job, err := s.Get(appID, id)
	if err != nil {
		return err
	}
	return s.sch.SubmitManual(job, priority, instanceParams, source)
}

// TriggerReturnInstance 同 Trigger,但返回创建的实例 ID 并支持 delayMS 延迟(对齐 PowerJob OpenAPI
// runJob):外部业务客户端需立即拿到 instanceId 追踪执行;delayMS>0 时立即返回 ID、延迟到点派发。
func (s *JobService) TriggerReturnInstance(appID, id int64, priority int, instanceParams string, delayMS int64, source string) (int64, error) {
	return s.TriggerReturnInstanceWithHeaders(appID, id, priority, instanceParams, delayMS, nil, source)
}

const maxTriggerDelayMS = int64(365 * 24 * time.Hour / time.Millisecond)

// TriggerReturnInstanceWithHeaders 同 TriggerReturnInstance,额外支持实例级 callbackHeaders 覆盖
// (允许 value="" 删除任务级同名默认头);校验并编码后独立存入实例表,不泄露给 worker。
func (s *JobService) TriggerReturnInstanceWithHeaders(appID, id int64, priority int, instanceParams string, delayMS int64, callbackHeaders map[string]string, source string) (int64, error) {
	if delayMS < 0 || delayMS > maxTriggerDelayMS {
		return 0, fmt.Errorf("%w: delay 超出合法范围(0 ~ 365 天)", ErrJobValidate)
	}
	job, err := s.Get(appID, id)
	if err != nil {
		return 0, err
	}
	var encodedHeaders string
	if len(callbackHeaders) > 0 {
		norm, err := domain.ValidateCallbackHeaders(callbackHeaders, true)
		if err != nil {
			return 0, fmt.Errorf("%w: %v", ErrJobValidate, err)
		}
		encodedHeaders = domain.EncodeCallbackHeaders(norm)
	}
	return s.sch.SubmitManualWithOptions(job, priority, instanceParams, time.Duration(delayMS)*time.Millisecond, encodedHeaders, source)
}
