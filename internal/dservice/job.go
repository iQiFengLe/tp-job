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
	st  *repository.Store
	sch *dispatch.Scheduler
}

func NewJobService(st *repository.Store, sch *dispatch.Scheduler) *JobService {
	return &JobService{st: st, sch: sch}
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

// Create 校验 + 推算 NextRunTime + 落库。
func (s *JobService) Create(job *domain.Job) error {
	// 来源标识:未带来源的视为本系统自建(填 uuid + SELF)。同步导入的 job 已预设 from,不覆盖。
	if job.FromID == "" {
		job.FromID = uuid.New().String()
	}
	if job.FromType == "" {
		job.FromType = "SELF"
	}
	if err := validateJob(job); err != nil {
		return fmt.Errorf("%w: %v", ErrJobValidate, err)
	}
	next, err := computeNextRun(job)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrJobValidate, err)
	}
	job.NextRunTime = next
	// Enabled 无 DB default(见 domain.Job tag):Create 直接写入 Go 侧真实值,RETURNING 回写一致,
	// 不再需要"Create 后补 Update 修正零值覆盖"的补丁。
	if err := s.st.Job.Create(job); err != nil {
		return err
	}
	s.sch.NotifyScheduleChanged() // 新 job 可能把最近到期提前,唤醒自适应睡眠的调度循环
	return nil
}

func validateJob(j *domain.Job) error {
	if j.Name == "" {
		return errors.New("name 不能为空")
	}
	if j.ExecuteType == "" {
		j.ExecuteType = "http"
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

// Update 部分更新(指针字段)。调度相关字段(schedule_kind/schedule_expr/enabled)变化时
// 重算 next_run_time——否则把 api 改 cron、启用 disabled job 等会因 next_run 未刷新而永不触发。
func (s *JobService) Update(appID, id int64, fields map[string]any) error {
	if len(fields) == 0 {
		return nil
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
	// 调度字段变化需重算 next_run;扩展选项变化需合并进 Options JSON——两者都要读现有 job,合并读一次。
	if hasScheduleChange(fields) || hasOptionsChange(fields) {
		cur, err := s.Get(appID, id)
		if err != nil {
			return err
		}
		if hasScheduleChange(fields) {
			applyJobFields(cur, fields) // 合并待更新字段到 job 副本,据此重算与校验
			if err := validateJob(cur); err != nil {
				return fmt.Errorf("%w: %v", ErrJobValidate, err)
			}
			next, err := computeNextRun(cur)
			if err != nil {
				return fmt.Errorf("%w: %v", ErrJobValidate, err)
			}
			if next != nil {
				fields["next_run_time"] = *next
			} else {
				fields["next_run_time"] = nil
			}
		}
		if hasOptionsChange(fields) {
			if err := mergeJobOpts(cur, fields); err != nil {
				return fmt.Errorf("%w: %v", ErrJobValidate, err)
			}
		}
	}
	if err := s.st.Job.Update(id, fields); err != nil {
		return err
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
		case "start_time":
			if t, ok := v.(*time.Time); ok {
				j.StartTime = t
			}
		case "end_time":
			if t, ok := v.(*time.Time); ok {
				j.EndTime = t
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
func (s *JobService) Delete(appID, id int64) error {
	return s.st.DB.Transaction(func(tx *gorm.DB) error {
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
	})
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

// TriggerReturnInstanceWithHeaders 同 TriggerReturnInstance,额外支持实例级 callbackHeaders 覆盖
// (允许 value="" 删除任务级同名默认头);校验并编码后独立存入实例表,不泄露给 worker。
func (s *JobService) TriggerReturnInstanceWithHeaders(appID, id int64, priority int, instanceParams string, delayMS int64, callbackHeaders map[string]string, source string) (int64, error) {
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
