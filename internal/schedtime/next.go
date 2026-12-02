package schedtime

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/reugn/go-quartz/quartz"
	"github.com/robfig/cron/v3"
)

// 标准 5 段 cron + 部分描述符(@ hourly 等),与多数运维预期一致。
// 仅消费自建 job(Web 表单填的标准 cron)。PowerJob/Quartz 6~7 段表达式(含秒/年/?/L/W/#)
// 走 go-quartz 引擎,见 NextCron/ValidateCron。
var defaultParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow | cron.Descriptor)

// ErrNoFutureTrigger 表示表达式合法但已无未来触发时间(典型:Quartz 带年份段的一次性 cron 已过期)。
// 调用方用 errors.Is(err, ErrNoFutureTrigger) 与"语法非法"区分——前者应允许保存(next_run=nil 不触发,
// 对齐 PowerJob 允许保存过期 job),后者才拒绝。
var ErrNoFutureTrigger = errors.New("表达式已过期,无未来触发时间")

// ValidateCron 校验 cron 表达式合法性(双引擎):
//  1. robfig 5 段 + Descriptor(自建 cron 优先,语义不变);
//  2. go-quartz Quartz 6/7 段(含秒/年/?/L/W/#,PowerJob 同步任务用)。
func ValidateCron(expr string) error {
	if expr == "" {
		return fmt.Errorf("cron 表达式不能为空")
	}
	if _, err := defaultParser.Parse(expr); err == nil {
		return nil
	}
	if _, err := quartz.NewCronTrigger(expr); err != nil {
		return fmt.Errorf("非法 cron 表达式 %q: %w", expr, err)
	}
	return nil
}

// NextCron 返回 cron 表达式在 from 之后的下一次触发时间(双引擎,见 ValidateCron)。
// Quartz 引擎用 time.Local,与 robfig(sch.Next 沿用 from 的 loc,from=time.Now() 即 Local)
// 对齐,确保业务时区(如 Asia/Shanghai)写入的"9 点"按本地时区触发。
// 无未来触发(如 Quartz 一次性 cron 已过期)→ 返回 error,调用方据此置 next_run=nil。
func NextCron(expr string, from time.Time) (time.Time, error) {
	loc := from.Location()
	if loc == nil {
		loc = time.Local
	}
	if sch, err := defaultParser.Parse(expr); err == nil {
		n := sch.Next(from)
		if n.IsZero() {
			return time.Time{}, fmt.Errorf("cron %q 无未来触发时间: %w", expr, ErrNoFutureTrigger)
		}
		return n, nil
	}
	trigger, err := quartz.NewCronTriggerWithLoc(expr, loc)
	if err != nil {
		return time.Time{}, fmt.Errorf("非法 cron 表达式 %q: %w", expr, err)
	}
	nextNs, err := trigger.NextFireTime(from.UnixNano()) // go-quartz 入参/返回均为 UnixNano
	if err != nil {
		// 已过期的一次性 cron:合法但无未来触发。末位 %w 包 ErrNoFutureTrigger,调用方据此与语法非法区分。
		return time.Time{}, fmt.Errorf("cron %q 无未来触发时间(%v): %w", expr, err, ErrNoFutureTrigger)
	}
	return time.Unix(0, nextNs).In(loc), nil
}

const (
	maxIntervalMS  = int64(365 * 24 * time.Hour / time.Millisecond)
	maxIntervalSec = int64(365 * 24 * time.Hour / time.Second)
)

// NextByKind 按统一 ScheduleKind 计算下次执行时间(domain 模型用)。
//   - cron:标准 5 段表达式(或 Quartz 6/7 段,见 ValidateCron)
//   - fix_rate / fix_delay:毫秒数(正整数)
//   - delay:秒数(正整数)
//   - run_at:RFC3339 一次性定时;已过期(<=from)→ ErrNoFutureTrigger(合法可存,next_run=nil 不触发)
//   - api:返回 nil(不自动调度)
func NextByKind(kind, expr string, from time.Time) (*time.Time, error) {
	switch kind {
	case "cron":
		if expr == "" {
			return nil, fmt.Errorf("cron 缺少表达式")
		}
		n, err := NextCron(expr, from)
		if err != nil {
			return nil, err
		}
		return &n, nil
	case "fix_rate", "fix_delay":
		ms, err := strconv.ParseInt(expr, 10, 64)
		if err != nil || ms <= 0 {
			return nil, fmt.Errorf("%s 表达式必须是正整数毫秒", kind)
		}
		// 乘法前先检查上限,防止极大 int64 乘 Millisecond 回绕成小正数绕过校验。
		if ms > maxIntervalMS {
			return nil, fmt.Errorf("%s 表达式超出合理范围(0~1年)", kind)
		}
		d := time.Duration(ms) * time.Millisecond
		n := from.Add(d)
		return &n, nil
	case "delay":
		sec, err := strconv.ParseInt(expr, 10, 64)
		if err != nil || sec <= 0 {
			return nil, fmt.Errorf("delay 表达式必须是正整数秒")
		}
		if sec > maxIntervalSec {
			return nil, fmt.Errorf("delay 表达式超出合理范围(0~1年)")
		}
		d := time.Duration(sec) * time.Second
		n := from.Add(d)
		return &n, nil
	case "run_at":
		if expr == "" {
			return nil, fmt.Errorf("run_at 缺少时间表达式(RFC3339)")
		}
		tm, err := time.Parse(time.RFC3339, expr)
		if err != nil {
			return nil, fmt.Errorf("run_at 表达式必须是 RFC3339 时间: %w", err)
		}
		if !tm.After(from) {
			// 已过期的合法一次性定时:与过期一次性 cron 同语义——允许保存,next_run=nil 不触发。
			return nil, fmt.Errorf("run_at %q 已过期,无未来触发时间: %w", expr, ErrNoFutureTrigger)
		}
		// 统一转成 from 所在时区(通常为 time.Local),避免 SQLite 按混合偏移文本字典序比较出错。
		if loc := from.Location(); loc != nil {
			tm = tm.In(loc)
		}
		return &tm, nil
	case "api", "":
		return nil, nil
	}
	return nil, fmt.Errorf("未知 schedule_kind: %s", kind)
}

