package schedtime

import (
	"errors"
	"testing"
	"time"
)

// Quartz 周日=1,周一=2,...,周六=7;Go time.Weekday Sunday=0,...,Saturday=6。
// 业务 buildCron WEEK 模式把 Java 周一(1)→quartz 2、周二→3;下方断言用 Go Weekday。

func TestValidateCron(t *testing.T) {
	valid := []string{
		"*/5 * * * *", // robfig 5 段
		"@daily",      // robfig Descriptor
		"0 0 9 * * ? *",
		"0 0 9 ? * 3 *", // Quartz 周二
		"0 0 9 6 * ? *",
		"0 0 9 6 7 ? *",
		"0 0 9 6 7 ? 2099",
		"0 0 0 L * ?",    // Quartz 月末
		"0 15 10 ? * 6L", // 每月最后一个周五
	}
	for _, e := range valid {
		if err := ValidateCron(e); err != nil {
			t.Errorf("ValidateCron(%q) 期望合法,得 %v", e, err)
		}
	}
	invalid := []string{
		"",        // 空
		"9 9 9",   // 缺字段(robfig 5 段不够、go-quartz 6/7 段也不够)
		"abc def", // 乱码
	}
	for _, e := range invalid {
		if err := ValidateCron(e); err == nil {
			t.Errorf("ValidateCron(%q) 期望非法", e)
		}
	}
}

func TestNextCronRobfig(t *testing.T) {
	now := time.Now()
	next, err := NextCron("*/5 * * * *", now)
	if err != nil {
		t.Fatalf("robfig */5: %v", err)
	}
	if !next.After(now) {
		t.Errorf("robfig */5 next %v 不在 now %v 之后", next, now)
	}
}

func TestNextCronQuartzModes(t *testing.T) {
	now := time.Now()
	for _, expr := range []string{
		"0 0 9 * * ? *", // DAY
		"0 0 9 ? * 3 *", // WEEK(周二)
		"0 0 9 6 * ? *", // MONTH
		"0 0 9 6 7 ? *", // YEAR
		"0 0 0 L * ?",   // 月末
	} {
		next, err := NextCron(expr, now)
		if err != nil {
			t.Errorf("NextCron(%q): %v", expr, err)
			continue
		}
		if !next.After(now) {
			t.Errorf("NextCron(%q) next %v 不在 now 之后", expr, next)
		}
	}
	// 周二语义核验:0 0 9 ? * 3 * → 下次落在周二(Go Weekday)
	next, err := NextCron("0 0 9 ? * 3 *", now)
	if err != nil {
		t.Fatalf("周二 cron: %v", err)
	}
	if w := next.Weekday(); w != time.Tuesday {
		t.Errorf("期望周二,得 %v(next=%v)", w, next)
	}
}

func TestNextCronNoneExpired(t *testing.T) {
	now := time.Now()
	_, err := NextCron("0 0 9 1 1 ? 2020", now) // 2020 已过
	if err == nil {
		t.Fatal("过期 NONE cron 期望返回无未来触发 error")
	}
	if !errors.Is(err, ErrNoFutureTrigger) {
		t.Errorf("过期 cron 期望 errors.Is(ErrNoFutureTrigger),得 %v", err)
	}
}

func TestNextCronNoneFuture(t *testing.T) {
	now := time.Now()
	next, err := NextCron("0 0 9 1 1 ? 2099", now) // 2099-01-01 09:00
	if err != nil {
		t.Fatalf("未来 NONE: %v", err)
	}
	if next.Year() != 2099 {
		t.Errorf("期望 2099,得 %v", next.Year())
	}
}

func TestNextByKindRunAt(t *testing.T) {
	now := time.Now()

	// 未来时刻:一次性触发,返回该时刻(含毫秒/Z 的 RFC3339,对齐前端 dayjs.toISOString())
	future := now.Add(time.Hour).UTC().Format(time.RFC3339)
	next, err := NextByKind("run_at", future, now)
	if err != nil {
		t.Fatalf("未来 run_at: %v", err)
	}
	want, _ := time.Parse(time.RFC3339, future)
	if !next.Equal(want) {
		t.Errorf("run_at next 期望 %v,得 %v", want, *next)
	}

	// 已过期:合法但无未来触发 → ErrNoFutureTrigger(允许保存,next_run=nil 不触发)
	past := now.Add(-time.Hour).UTC().Format(time.RFC3339)
	if _, err := NextByKind("run_at", past, now); !errors.Is(err, ErrNoFutureTrigger) {
		t.Errorf("过期 run_at 期望 ErrNoFutureTrigger,得 %v", err)
	}

	// 语法非法:普通 error(非 ErrNoFutureTrigger),保存/导入应拦
	for _, bad := range []string{"", "not-a-time", "2026-08-03 12:00:00"} {
		if _, err := NextByKind("run_at", bad, now); err == nil || errors.Is(err, ErrNoFutureTrigger) {
			t.Errorf("非法 run_at %q 期望语法错误,得 %v", bad, err)
		}
	}
}

func TestNextCronImpossibleDateAndIntervalOverflow(t *testing.T) {
	now := time.Now()
	// 2 月 31 日无未来触发,不得返回零值 0001-01-01
	if n, err := NextCron("0 0 31 2 *", now); !errors.Is(err, ErrNoFutureTrigger) || !n.IsZero() {
		t.Fatalf("不可能日期应返 ErrNoFutureTrigger, got next=%v err=%v", n, err)
	}
	// 极大数乘法回绕攻击必须拒绝
	if _, err := NextByKind("fix_rate", "18446744073710", now); err == nil {
		t.Fatal("fix_rate 溢出回绕值应拒绝")
	}
	if _, err := NextByKind("delay", "18446744074", now); err == nil {
		t.Fatal("delay 溢出回绕值应拒绝")
	}
}
