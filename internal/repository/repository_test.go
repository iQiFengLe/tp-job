package repository

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"tp-job/internal/domain"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "test.db")), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	st, err := FromDB(db)
	if err != nil {
		t.Fatalf("FromDB: %v", err)
	}
	return st
}

func TestAppCRUD(t *testing.T) {
	st := newTestStore(t)
	app := &domain.App{AppName: "demo", Password: "h", Status: 1}
	if err := st.App.Create(app); err != nil {
		t.Fatalf("create: %v", err)
	}
	if app.ID == 0 {
		t.Fatal("ID 应自增(不可用户指定)")
	}
	got, err := st.App.GetByName("demo")
	if err != nil || got.ID != app.ID {
		t.Fatalf("GetByName 失败: got=%v err=%v", got, err)
	}
}

// NextDueTime:返回启用 job 中最近的 next_run_time;禁用/nil 游标不参与,空库返回 nil。
// 是调度器自适应睡眠(nextScanDelay)的数据源。
func TestNextDueTime(t *testing.T) {
	st := newTestStore(t)
	if due, err := st.Job.NextDueTime(); err != nil || due != nil {
		t.Fatalf("空库应返回 nil: due=%v err=%v", due, err)
	}
	now := time.Now()
	far, near, disabledNear := now.Add(2*time.Hour), now.Add(time.Hour), now.Add(30*time.Minute)
	mk := func(name string, enabled bool, next *time.Time) {
		j := &domain.Job{AppID: 1, Name: name, ExecuteType: "http", Enabled: enabled, NextRunTime: next,
			FromID: name, FromType: "SELF"} // idx_job_from(app_id,from_id,from_type) 唯一:from_id 需互异
		if err := st.Job.Create(j); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}
	mk("far", true, &far)
	mk("near", true, &near)
	mk("disabled-near", false, &disabledNear) // 禁用:即使更近也不参与
	mk("nil-next", true, nil)
	due, err := st.Job.NextDueTime()
	if err != nil || due == nil || !due.Equal(near) {
		t.Fatalf("应返回启用 job 的最近到期: due=%v want=%v err=%v", due, near, err)
	}
}

func TestJobAdvanceNextRun(t *testing.T) {
	st := newTestStore(t)
	now := time.Now()
	later := now.Add(time.Hour)
	job := &domain.Job{AppID: 1, Name: "j", ExecuteType: "http", NextRunTime: &now}
	if err := st.Job.Create(job); err != nil {
		t.Fatal(err)
	}
	// AppName 唯一约束:同 app 第二个 job 应允许(不要求 job 名唯一)
	if _, _, err := st.Job.List(1, 1, 20); err != nil {
		t.Fatalf("List: %v", err)
	}

	ok, err := st.Job.AdvanceNextRun(job.ID, now, &later)
	if err != nil || !ok {
		t.Fatalf("首次推进应成功: ok=%v err=%v", ok, err)
	}
	// oldNext 不匹配 → 认领失败(防并发重复触发)
	ok, _ = st.Job.AdvanceNextRun(job.ID, now, &later)
	if ok {
		t.Fatal("oldNext 不匹配应判为已被认领")
	}
}

func TestInstanceTerminalGuard(t *testing.T) {
	st := newTestStore(t)
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning}
	if err := st.Instance.Create(ins); err != nil {
		t.Fatal(err)
	}
	if err := st.Instance.UpdateResult(ins.ID, domain.StatusSuccess, "ok"); err != nil {
		t.Fatal(err)
	}
	// 终态守护:迟到 failed 不应覆盖 success
	if err := st.Instance.UpdateResult(ins.ID, domain.StatusFailed, "late"); err != nil {
		t.Fatal(err)
	}
	got, _ := st.Instance.Get(ins.ID)
	if got.Status != domain.StatusSuccess {
		t.Fatalf("终态不应被乱序上报覆盖, got %s", got.Status)
	}
}

func TestInstanceRetryDue(t *testing.T) {
	st := newTestStore(t)
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusFailed}
	if err := st.Instance.Create(ins); err != nil {
		t.Fatal(err)
	}
	if err := st.Instance.SetNextRetryTime(ins.ID, time.Now().Add(-time.Second)); err != nil {
		t.Fatal(err)
	}
	list, err := st.Instance.ListRetryDue(time.Now(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 1 || list[0].ID != ins.ID {
		t.Fatalf("应命中 1 个到期重试, got %d", len(list))
	}
	// ClearNextRetryTime 去重
	got, _ := st.Instance.ClearNextRetryTime(ins.ID)
	if !got {
		t.Fatal("首次清应抢到")
	}
	got2, _ := st.Instance.ClearNextRetryTime(ins.ID)
	if got2 {
		t.Fatal("二次清应空手而归(去重)")
	}
}

// CountByStatus:按状态分组计数 + since 窗口(trigger_time)过滤 + 跨 app 隔离。
func TestInstanceCountByStatus(t *testing.T) {
	st := newTestStore(t)
	now := time.Now()
	mk := func(appID int64, status string, trig time.Time) {
		if err := st.Instance.Create(&domain.Instance{
			JobID: 1, AppID: appID, Status: status, TriggerType: "manual", TriggerTime: trig,
		}); err != nil {
			t.Fatalf("create instance: %v", err)
		}
	}
	mk(1, domain.StatusSuccess, now)
	mk(1, domain.StatusSuccess, now)
	mk(1, domain.StatusFailed, now)
	mk(1, domain.StatusQueued, now.Add(-48*time.Hour)) // 24h 窗口外
	mk(2, domain.StatusSuccess, now)                   // 跨 app,不计入

	// 24h 窗口:3 条(2 success + 1 failed),窗口外 queued 与跨 app 均不计
	by, total, err := st.Instance.CountByStatus(1, now.Add(-24*time.Hour))
	if err != nil {
		t.Fatalf("CountByStatus: %v", err)
	}
	if total != 3 || by[domain.StatusSuccess] != 2 || by[domain.StatusFailed] != 1 {
		t.Fatalf("窗口计数不符: total=%d by=%v", total, by)
	}
	if _, ok := by[domain.StatusQueued]; ok {
		t.Fatalf("窗口外 queued 不应计入: %v", by)
	}

	// since 零值=全量:4 条
	by, total, err = st.Instance.CountByStatus(1, time.Time{})
	if err != nil {
		t.Fatalf("CountByStatus 全量: %v", err)
	}
	if total != 4 || by[domain.StatusQueued] != 1 {
		t.Fatalf("全量计数不符: total=%d by=%v", total, by)
	}
}
