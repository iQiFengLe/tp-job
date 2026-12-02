package repository

import (
	"errors"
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

func TestInstanceGetLatestByRootAndListRoot(t *testing.T) {
	st := newTestStore(t)
	now := time.Now()
	root := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusFailed, TriggerTime: now}
	if err := st.Instance.Create(root); err != nil {
		t.Fatalf("create root: %v", err)
	}
	// 尚未重试: GetLatestByRoot 与 List(RootID) 均应包含根实例自身
	got, err := st.Instance.GetLatestByRoot(root.ID)
	if err != nil || got.ID != root.ID {
		t.Fatalf("未重试时应返根实例 %d, got=%v err=%v", root.ID, got, err)
	}
	list, total, err := st.Instance.List(InstanceFilter{AppID: 1, RootID: root.ID, Page: 1, Size: 10})
	if err != nil || total != 1 || len(list) != 1 || list[0].ID != root.ID {
		t.Fatalf("List(RootID) 应含根实例: total=%d list=%v err=%v", total, list, err)
	}

	// 追加两次重试
	r1 := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusFailed, RetryIndex: 1, RootInstanceID: root.ID, TriggerTime: now.Add(time.Second)}
	r2 := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning, RetryIndex: 2, RootInstanceID: root.ID, TriggerTime: now.Add(2 * time.Second)}
	if err := st.Instance.Create(r1); err != nil {
		t.Fatal(err)
	}
	if err := st.Instance.Create(r2); err != nil {
		t.Fatal(err)
	}

	got, err = st.Instance.GetLatestByRoot(root.ID)
	if err != nil || got.ID != r2.ID {
		t.Fatalf("多次重试应返最新 %d, got=%v err=%v", r2.ID, got, err)
	}
	list, total, err = st.Instance.List(InstanceFilter{AppID: 1, RootID: root.ID, Page: 1, Size: 10})
	if err != nil || total != 3 || len(list) != 3 {
		t.Fatalf("List(RootID) 应返回整条链 3 条, got total=%d len=%d err=%v", total, len(list), err)
	}
	if _, err := st.Instance.GetLatestByRoot(0); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Errorf("rootID=0 应返 ErrRecordNotFound, got %v", err)
	}
	if _, err := st.Instance.GetLatestByRoot(99999); !errors.Is(err, gorm.ErrRecordNotFound) {
		t.Errorf("不存在 rootID 应返 ErrRecordNotFound, got %v", err)
	}
}

func TestInstanceUpdateProgressWithCallback(t *testing.T) {
	st := newTestStore(t)
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning, TriggerTime: time.Now()}
	if err := st.Instance.Create(ins); err != nil {
		t.Fatal(err)
	}

	msg1 := "step 1"
	res1 := `{"k":1}`
	now := time.Now()
	build := func(latest *domain.Instance) *domain.Callback {
		return &domain.Callback{
			JobID: latest.JobID, AppID: latest.AppID, EventStatus: domain.CallbackEventProgress,
			URL: "http://cb", Payload: "{}", State: domain.CallbackPending, NextRetryAt: &now,
		}
	}
	rows, err := st.Instance.UpdateProgressWithCallback(ins.ID, 42.5, &msg1, &res1, build)
	if err != nil || rows != 1 {
		t.Fatalf("UpdateProgressWithCallback 应更新 1 行, rows=%d err=%v", rows, err)
	}
	got, _ := st.Instance.Get(ins.ID)
	if got.Progress != 42.5 || got.ProgressMessage != "step 1" || got.Result != `{"k":1}` {
		t.Fatalf("进度字段不符: %+v", got)
	}
	var cbCount int64
	st.DB.Model(&domain.Callback{}).Where("instance_id = ?", ins.ID).Count(&cbCount)
	if cbCount != 1 {
		t.Fatalf("应写入 1 条回调, got %d", cbCount)
	}

	// nil 指针不覆盖已有 progress_message / result
	rows, err = st.Instance.UpdateProgressWithCallback(ins.ID, 60.125, nil, nil, nil)
	if err != nil || rows != 1 {
		t.Fatalf("二次进度更新应成功: rows=%d err=%v", rows, err)
	}
	got, _ = st.Instance.Get(ins.ID)
	if got.Progress != 60.125 || got.ProgressMessage != "step 1" || got.Result != `{"k":1}` {
		t.Fatalf("nil 不应擦除旧字段: %+v", got)
	}

	// 终态守护: success 后不再更新进度也不插回调
	if err := st.Instance.UpdateResult(ins.ID, domain.StatusSuccess, "done"); err != nil {
		t.Fatal(err)
	}
	rows, err = st.Instance.UpdateProgressWithCallback(ins.ID, 99, &msg1, nil, build)
	if err != nil || rows != 0 {
		t.Fatalf("终态后应拒绝更新进度: rows=%d err=%v", rows, err)
	}
	st.DB.Model(&domain.Callback{}).Where("instance_id = ?", ins.ID).Count(&cbCount)
	if cbCount != 1 {
		t.Fatalf("终态后不应新增回调, got %d", cbCount)
	}
}

func TestInstanceUpdateResultWithProgressAndCallback(t *testing.T) {
	st := newTestStore(t)
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusWaitingReceive, TriggerTime: time.Now()}
	if err := st.Instance.Create(ins); err != nil {
		t.Fatal(err)
	}
	p := 88.125
	msg := "almost"
	rows, err := st.Instance.UpdateResultWithProgressAndCallback(ins.ID, domain.StatusRunning, "working", &p, &msg, nil)
	if err != nil || rows != 1 {
		t.Fatalf("UpdateResultWithProgressAndCallback 应更新 1 行: rows=%d err=%v", rows, err)
	}
	got, _ := st.Instance.Get(ins.ID)
	if got.Status != domain.StatusRunning || got.Progress != 88.125 || got.ProgressMessage != "almost" || got.Result != "working" {
		t.Fatalf("状态与进度落库不符: %+v", got)
	}
}
