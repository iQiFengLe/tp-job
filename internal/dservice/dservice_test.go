package dservice

import (
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"tp-job/internal/dispatch"
	"tp-job/internal/domain"
	"tp-job/internal/instancelog"
	"tp-job/internal/repository"
	"tp-job/internal/workerreg"
)

func discardLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func newSvc(t *testing.T) (*repository.Store, *dispatch.Scheduler, *instancelog.Logger) {
	t.Helper()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "t.db")), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if sqlDB, err := db.DB(); err == nil {
			_ = sqlDB.Close()
		}
	})
	st, err := repository.FromDB(db)
	if err != nil {
		t.Fatal(err)
	}
	reg := workerreg.New(time.Minute, nil)
	il := instancelog.New(t.TempDir(), 0)
	sch := dispatch.NewScheduler(st, dispatch.New(reg, time.Second), il, 50*time.Millisecond, discardLog(), dispatch.NoopCallbackBuilder{})
	return st, sch, il
}

func TestAppCreateVerifyDelete(t *testing.T) {
	st, _, _ := newSvc(t)
	appSvc := NewAppService(st)

	app, err := appSvc.Create("demo", "pass123", 0)
	if err != nil {
		t.Fatal(err)
	}
	if app.ID == 0 {
		t.Fatal("ID 应自增")
	}
	// Verify 正确密码
	if _, err := appSvc.Verify("demo", "pass123"); err != nil {
		t.Fatalf("Verify 应成功: %v", err)
	}
	// Verify 错误密码
	if _, err := appSvc.Verify("demo", "wrong"); err == nil {
		t.Fatal("错误密码应失败")
	}
	// 删除:无 job 应成功
	if err := appSvc.Delete(app.ID); err != nil {
		t.Fatalf("删除应成功: %v", err)
	}
}

// App 下有 job → 拒绝删除。
func TestAppDeleteInUse(t *testing.T) {
	st, sch, _ := newSvc(t)
	appSvc, jobSvc := NewAppService(st), NewJobService(st, sch)
	app, _ := appSvc.Create("a", "p", 0)
	job := &domain.Job{AppID: app.ID, Name: "j", ExecuteType: "http", ScheduleKind: "api", Enabled: true}
	if err := jobSvc.Create(job); err != nil {
		t.Fatal(err)
	}
	if err := appSvc.Delete(app.ID); err != ErrAppInUse {
		t.Fatalf("应拒绝删除(InUse), got %v", err)
	}
}

// Job.Create:cron 推算 next_run;disabled 不推算。
func TestJobCreateNextRun(t *testing.T) {
	st, sch, _ := newSvc(t)
	jobSvc := NewJobService(st, sch)
	appSvc := NewAppService(st)
	app, _ := appSvc.Create("a", "p", 0)

	// enabled cron → 有 next_run
	j := &domain.Job{AppID: app.ID, Name: "j1", ExecuteType: "http",
		ScheduleKind: "cron", ScheduleExpr: "*/1 * * * *", Enabled: true}
	if err := jobSvc.Create(j); err != nil {
		t.Fatal(err)
	}
	if j.NextRunTime == nil {
		t.Fatal("enabled cron 应有 next_run_time")
	}
	// disabled → 无 next_run
	j2 := &domain.Job{AppID: app.ID, Name: "j2", ExecuteType: "http",
		ScheduleKind: "cron", ScheduleExpr: "*/1 * * * *", Enabled: false}
	if err := jobSvc.Create(j2); err != nil {
		t.Fatal(err)
	}
	if j2.NextRunTime != nil {
		t.Fatal("disabled 应无 next_run_time")
	}
	// 非法 kind → 报错
	if err := jobSvc.Create(&domain.Job{AppID: app.ID, Name: "x", ScheduleKind: "bogus"}); err == nil {
		t.Fatal("非法 kind 应报错")
	}
}

// validateJob:start_time 晚于 end_time → 报错(生效窗口非法)。
func TestJobValidateWindow(t *testing.T) {
	st, sch, _ := newSvc(t)
	jobSvc := NewJobService(st, sch)
	appSvc := NewAppService(st)
	app, _ := appSvc.Create("a", "p", 0)

	start := time.Now().Add(time.Hour)
	end := time.Now()
	if err := jobSvc.Create(&domain.Job{AppID: app.ID, Name: "j", ExecuteType: "http",
		ScheduleKind: "cron", ScheduleExpr: "*/1 * * * *",
		StartTime: &start, EndTime: &end, Enabled: true}); err == nil {
		t.Fatal("start_time 晚于 end_time 应报错")
	}
}

// Job.Create run_at(一次性定时):未来时刻推算 next_run;已过期合法放行(next_run=nil 不触发);
// 语法非法拒绝。
func TestJobCreateRunAt(t *testing.T) {
	st, sch, _ := newSvc(t)
	jobSvc := NewJobService(st, sch)
	appSvc := NewAppService(st)
	app, _ := appSvc.Create("a", "p", 0)

	// 未来时刻 → next_run 指向该时刻
	future := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	j := &domain.Job{AppID: app.ID, Name: "j1", ExecuteType: "http",
		ScheduleKind: "run_at", ScheduleExpr: future, Enabled: true}
	if err := jobSvc.Create(j); err != nil {
		t.Fatal(err)
	}
	if j.NextRunTime == nil {
		t.Fatal("未来 run_at 应有 next_run_time")
	}
	// 已过期 → 合法放行,next_run=nil(对齐过期一次性 cron)
	past := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	j2 := &domain.Job{AppID: app.ID, Name: "j2", ExecuteType: "http",
		ScheduleKind: "run_at", ScheduleExpr: past, Enabled: true}
	if err := jobSvc.Create(j2); err != nil {
		t.Fatalf("过期 run_at 应放行: %v", err)
	}
	if j2.NextRunTime != nil {
		t.Fatal("过期 run_at 应 next_run=nil(不触发)")
	}
	// 语法非法 → 拒绝
	if err := jobSvc.Create(&domain.Job{AppID: app.ID, Name: "j3", ExecuteType: "http",
		ScheduleKind: "run_at", ScheduleExpr: "not-a-time", Enabled: true}); err == nil {
		t.Fatal("非法 run_at 表达式应报错")
	}
}

// SetPriority:仅 queued 实例可调(非 queued→ErrInstanceNotQueued);queued 通过时 DB 写入新 priority。
// 内存堆同步(sch.UpdateQueuedPriority)由 scheduler_test.TestUpdateQueuedPriority 覆盖,此处聚焦 service 编排。
func TestSetPriority(t *testing.T) {
	st, sch, il := newSvc(t)
	appSvc := NewAppService(st)
	insSvc := NewInstanceService(st, sch, il, dispatch.NoopCallbackBuilder{})
	app, _ := appSvc.Create("a", "p", 0)
	_ = st.Job.Create(&domain.Job{ID: 1, AppID: app.ID, Name: "j", ExecuteType: "http", MaxConcurrency: 1})

	// queued 实例:调整成功,DB 写入新 priority
	queued := &domain.Instance{JobID: 1, AppID: app.ID, Status: domain.StatusQueued, TriggerType: "manual", Priority: 0}
	_ = st.Instance.Create(queued)
	if err := insSvc.SetPriority(queued.ID, 7); err != nil {
		t.Fatalf("queued 实例应可调, got %v", err)
	}
	got, _ := st.Instance.Get(queued.ID)
	if got.Priority != 7 {
		t.Fatalf("DB priority 应=7, got %d", got.Priority)
	}

	// running 实例:拒绝 → ErrInstanceNotQueued(push 架构下已派发,调整无意义)
	running := &domain.Instance{JobID: 1, AppID: app.ID, Status: domain.StatusRunning, TriggerType: "manual"}
	_ = st.Instance.Create(running)
	if err := insSvc.SetPriority(running.ID, 3); !errors.Is(err, ErrInstanceNotQueued) {
		t.Fatalf("running 实例应返回 ErrInstanceNotQueued, got %v", err)
	}

	// 不存在的实例:Get 报错(ErrInstanceNotFound)
	if err := insSvc.SetPriority(99999, 1); err == nil {
		t.Fatal("不存在的实例应报错")
	}
}

// Update 清空 start_time(fields 值为 *time.Time nil) → gorm map 应写 NULL,确认清空生效。
// 回归:own 时间戳 0=清空 依赖 gorm 对 map nil 写 NULL(非跳过)。
func TestJobUpdateClearStartTime(t *testing.T) {
	st, sch, _ := newSvc(t)
	jobSvc := NewJobService(st, sch)
	appSvc := NewAppService(st)
	app, _ := appSvc.Create("a", "p", 0)
	start := time.Now().Add(time.Hour)
	j := &domain.Job{AppID: app.ID, Name: "j", ExecuteType: "http",
		ScheduleKind: "cron", ScheduleExpr: "*/1 * * * *", StartTime: &start, Enabled: true}
	if err := jobSvc.Create(j); err != nil {
		t.Fatal(err)
	}
	// own UpdateJobReqToFields 对 ms<=0 产出 (*time.Time)(nil)
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{"start_time": (*time.Time)(nil)}); err != nil {
		t.Fatalf("Update 失败: %v", err)
	}
	got, err := st.Job.Get(app.ID, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.StartTime != nil {
		t.Fatalf("start_time 应被清空(nil), got %v", got.StartTime)
	}
}

// Trigger:经 SubmitManual 产生 queued 实例。
func TestJobTrigger(t *testing.T) {
	st, sch, il := newSvc(t)
	jobSvc := NewJobService(st, sch)
	insSvc := NewInstanceService(st, sch, il, dispatch.NoopCallbackBuilder{})
	appSvc := NewAppService(st)
	app, _ := appSvc.Create("a", "p", 0)
	job := &domain.Job{AppID: app.ID, Name: "j", ExecuteType: "http", ScheduleKind: "api", Enabled: true}
	_ = jobSvc.Create(job)

	// 手动触发需要一个在线 worker 让 dispatcher 派出去;这里只验证 SubmitManual 落库 queued
	mw := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) }))
	defer mw.Close()
	// 注意:此 sch 的 reg 无 worker,SubmitManual 仍会落 queued 实例
	if err := jobSvc.Trigger(app.ID, job.ID, 5, "iparams", "test"); err != nil {
		t.Fatal(err)
	}
	var queued []domain.Instance
	st.DB.Where("status = ? AND trigger_type = ?", domain.StatusQueued, "manual").Find(&queued)
	if len(queued) != 1 {
		t.Fatalf("应 1 个 queued 手动实例, got %d", len(queued))
	}
	if queued[0].JobInstanceParams != "iparams" || queued[0].Priority != 5 {
		t.Fatalf("实例参数/优先级不符: %+v", queued[0])
	}
	_ = insSvc
}

// ReportStatus:终态守护 + 白名单;终态时 ReleaseInFlight(幂等,无槽也安全)。
func TestInstanceReportStatus(t *testing.T) {
	st, sch, il := newSvc(t)
	insSvc := NewInstanceService(st, sch, il, dispatch.NoopCallbackBuilder{})
	_ = st.App.Create(&domain.App{ID: 1, AppName: "a"})
	ins := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning}
	_ = st.Instance.Create(ins)

	// 非法 status 拒绝
	if err := insSvc.ReportStatus(ins.ID, "hacked", ""); err == nil {
		t.Fatal("非法 status 应拒绝")
	}
	// running → success
	if err := insSvc.ReportStatus(ins.ID, domain.StatusSuccess, "ok"); err != nil {
		t.Fatal(err)
	}
	// 终态守护:success 后报 failed 不覆盖
	_ = insSvc.ReportStatus(ins.ID, domain.StatusFailed, "late")
	got, _ := st.Instance.Get(ins.ID)
	if got.Status != domain.StatusSuccess {
		t.Fatalf("终态不应被覆盖, got %s", got.Status)
	}
}

// Update:调度字段变化时重算 next_run(api→cron、禁用→启用 否则会永不触发);
// 非调度字段更新不重算;非法 cron 报错。
func TestJobUpdateReschedules(t *testing.T) {
	st, sch, _ := newSvc(t)
	jobSvc := NewJobService(st, sch)
	appSvc := NewAppService(st)
	app, _ := appSvc.Create("a", "p", 0)

	// api+enabled 创建 → 无 next_run
	j := &domain.Job{AppID: app.ID, Name: "j", ExecuteType: "http", ScheduleKind: "api", Enabled: true}
	if err := jobSvc.Create(j); err != nil {
		t.Fatal(err)
	}
	if j.NextRunTime != nil {
		t.Fatal("api 应无 next_run_time")
	}

	// 改成 cron → 应重算出 next_run(否则永不触发)
	cron := "*/1 * * * *"
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{
		"schedule_kind": "cron", "schedule_expr": cron,
	}); err != nil {
		t.Fatalf("Update 失败: %v", err)
	}
	got, _ := jobSvc.Get(app.ID, j.ID)
	if got.ScheduleKind != "cron" || got.ScheduleExpr != cron {
		t.Fatalf("调度字段未更新: %+v", got)
	}
	if got.NextRunTime == nil {
		t.Fatal("改成 cron 后应重算出 next_run_time")
	}

	// 禁用 → next_run 清空
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{"enabled": false}); err != nil {
		t.Fatalf("Update disable 失败: %v", err)
	}
	if g, _ := jobSvc.Get(app.ID, j.ID); g.NextRunTime != nil {
		t.Fatalf("禁用后 next_run 应清空, got %v", g.NextRunTime)
	}

	// 重新启用 → 又应有 next_run
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{"enabled": true}); err != nil {
		t.Fatalf("Update enable 失败: %v", err)
	}
	got3, _ := jobSvc.Get(app.ID, j.ID)
	if got3.NextRunTime == nil {
		t.Fatal("重新启用后应重算出 next_run_time")
	}

	// 非调度字段更新不重算 next_run(保持启用时的值)
	before := *got3.NextRunTime
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{"timeout_sec": 30}); err != nil {
		t.Fatalf("Update timeout 失败: %v", err)
	}
	got4, _ := jobSvc.Get(app.ID, j.ID)
	if got4.TimeoutSec != 30 {
		t.Fatalf("timeout_sec 应=30, got %d", got4.TimeoutSec)
	}
	if got4.NextRunTime == nil || !got4.NextRunTime.Equal(before) {
		t.Fatalf("非调度字段更新不应重算 next_run, before=%v after=%v", before, got4.NextRunTime)
	}

	// 非法 cron → 报错
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{"schedule_expr": "not-a-cron"}); err == nil {
		t.Fatal("非法 cron 应报错")
	}
}

func TestJobCallbackHeadersCreateUpdateAndClear(t *testing.T) {
	st, sch, _ := newSvc(t)
	appSvc, jobSvc := NewAppService(st), NewJobService(st, sch)
	app, _ := appSvc.Create("a", "p", 0)

	// 创建带合法回调头 + retry_jitter
	j := &domain.Job{
		AppID: app.ID, Name: "j", ScheduleKind: "api", Enabled: true,
		Options: domain.JobOptions{
			RetryJitter:     "0.5:1",
			CallbackHeaders: map[string]string{"x-api-key": "secret"},
		}.JSON(),
	}
	if err := jobSvc.Create(j); err != nil {
		t.Fatalf("Create 失败: %v", err)
	}
	got, _ := jobSvc.Get(app.ID, j.ID)
	if !reflect.DeepEqual(got.ParseOptions().CallbackHeaders, map[string]string{"X-Api-Key": "secret"}) {
		t.Fatalf("回调头应归一化落库: %+v", got.ParseOptions())
	}

	// 创建带非法保留头/空值 → ErrJobValidate
	bad1 := &domain.Job{AppID: app.ID, Name: "bad1", ScheduleKind: "api",
		Options: domain.JobOptions{CallbackHeaders: map[string]string{"Host": "evil"}}.JSON()}
	if err := jobSvc.Create(bad1); !errors.Is(err, ErrJobValidate) {
		t.Errorf("Host 保留头应返 ErrJobValidate, got %v", err)
	}
	bad2 := &domain.Job{AppID: app.ID, Name: "bad2", ScheduleKind: "api",
		Options: domain.JobOptions{CallbackHeaders: map[string]string{"X-Empty": ""}}.JSON()}
	if err := jobSvc.Create(bad2); !errors.Is(err, ErrJobValidate) {
		t.Errorf("任务级空值头应返 ErrJobValidate, got %v", err)
	}

	// Update 仅改 callback_headers 时保留原 retry_jitter
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{
		"callback_headers": map[string]string{"x-token": "t2"},
	}); err != nil {
		t.Fatalf("Update callback_headers 失败: %v", err)
	}
	got, _ = jobSvc.Get(app.ID, j.ID)
	opts := got.ParseOptions()
	if opts.RetryJitter != "0.5:1" || !reflect.DeepEqual(opts.CallbackHeaders, map[string]string{"X-Token": "t2"}) {
		t.Fatalf("Update 应保留 retry_jitter 并更新 callback_headers: %+v", opts)
	}

	// Update 传空 map 清空 callback_headers
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{
		"callback_headers": map[string]string{},
	}); err != nil {
		t.Fatalf("Update 清空 callback_headers 失败: %v", err)
	}
	got, _ = jobSvc.Get(app.ID, j.ID)
	if len(got.ParseOptions().CallbackHeaders) != 0 {
		t.Fatalf("传空 map 应清空 callback_headers: %+v", got.ParseOptions())
	}

	// Update 传非法头 → ErrJobValidate
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{
		"callback_headers": map[string]string{"Content-Type": "text/plain"},
	}); !errors.Is(err, ErrJobValidate) {
		t.Errorf("Update 非法头应返 ErrJobValidate, got %v", err)
	}
}

func TestJobTriggerReturnInstanceWithHeaders(t *testing.T) {
	st, sch, _ := newSvc(t)
	appSvc, jobSvc := NewAppService(st), NewJobService(st, sch)
	app, _ := appSvc.Create("a", "p", 0)
	j := &domain.Job{AppID: app.ID, Name: "j", ScheduleKind: "api", Enabled: true}
	_ = jobSvc.Create(j)

	id, err := jobSvc.TriggerReturnInstanceWithHeaders(app.ID, j.ID, 2, `{"f":1}`, 0,
		map[string]string{"x-trace": "1", "X-Drop": ""}, "test")
	if err != nil || id <= 0 {
		t.Fatalf("TriggerReturnInstanceWithHeaders 失败: id=%d err=%v", id, err)
	}
	ins, _ := st.Instance.Get(id)
	want := map[string]string{"X-Trace": "1", "X-Drop": ""}
	if !reflect.DeepEqual(ins.ParseCallbackHeaders(), want) {
		t.Fatalf("实例回调头落库不符: got=%v want=%v", ins.ParseCallbackHeaders(), want)
	}

	// 非法头返 ErrJobValidate
	if _, err := jobSvc.TriggerReturnInstanceWithHeaders(app.ID, j.ID, 0, "", 0,
		map[string]string{"Host": "x"}, "test"); !errors.Is(err, ErrJobValidate) {
		t.Errorf("非法实例回调头应返 ErrJobValidate, got %v", err)
	}
}

func TestInstanceReportProgressAndCallback(t *testing.T) {
	st, sch, il := newSvc(t)
	cbBuilder := dispatch.NewCallbackBuilder(true)
	appSvc, jobSvc := NewAppService(st), NewJobService(st, sch)
	insSvc := NewInstanceService(st, sch, il, cbBuilder)

	app, _ := appSvc.Create("a", "p", 0)
	j := &domain.Job{AppID: app.ID, Name: "j", ScheduleKind: "api", Enabled: true, CallbackURL: "http://biz/cb"}
	_ = jobSvc.Create(j)
	ins := &domain.Instance{JobID: j.ID, AppID: app.ID, Status: domain.StatusRunning, TriggerTime: time.Now()}
	_ = st.Instance.Create(ins)

	// 越界 / NaN 校验
	for _, bad := range []float64{-1, 100.1, math.NaN(), math.Inf(1)} {
		if err := insSvc.ReportProgress(ins.ID, ProgressUpdate{Progress: bad}); !errors.Is(err, ErrInstanceValidate) {
			t.Errorf("progress=%v 应返 ErrInstanceValidate, got %v", bad, err)
		}
	}

	// NotifyCallback=false: 更新并归一到 3 位小数, 不产回调
	msg1 := "half"
	if err := insSvc.ReportProgress(ins.ID, ProgressUpdate{
		Progress: 33.3336, ProgressMessage: &msg1, NotifyCallback: false,
	}); err != nil {
		t.Fatalf("ReportProgress 失败: %v", err)
	}
	got, _ := insSvc.Get(ins.ID)
	if got.Progress != 33.334 || got.ProgressMessage != "half" {
		t.Fatalf("进度未按 3 位小数归一: %+v", got)
	}
	var cbs []domain.Callback
	st.DB.Where("instance_id = ?", ins.ID).Find(&cbs)
	if len(cbs) != 0 {
		t.Fatalf("NotifyCallback=false 不应插回调, got %d", len(cbs))
	}

	// NotifyCallback=true: 更新进度+result 并写入 event_status=progress 回调(instance.status 仍为 running)
	res2 := `{"part":2}`
	if err := insSvc.ReportProgress(ins.ID, ProgressUpdate{
		Progress: 66.5, Result: &res2, NotifyCallback: true,
	}); err != nil {
		t.Fatalf("ReportProgress notify 失败: %v", err)
	}
	st.DB.Where("instance_id = ?", ins.ID).Find(&cbs)
	if len(cbs) != 1 || cbs[0].EventStatus != domain.CallbackEventProgress {
		t.Fatalf("应写入 1 条 progress 回调, got %+v", cbs)
	}
	var payload struct {
		EventStatus string `json:"event_status"`
		Instance    struct {
			Status          string  `json:"status"`
			Progress        float64 `json:"progress"`
			ProgressMessage string  `json:"progress_message"`
			Result          string  `json:"result"`
		} `json:"instance"`
	}
	if err := json.Unmarshal([]byte(cbs[0].Payload), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.EventStatus != "progress" || payload.Instance.Status != domain.StatusRunning ||
		payload.Instance.Progress != 66.5 || payload.Instance.ProgressMessage != "half" || payload.Instance.Result != `{"part":2}` {
		t.Fatalf("progress 回调 payload 不符: %+v", payload)
	}

	// 终态守护: success 后不再更新也不产回调
	if err := insSvc.ReportStatus(ins.ID, domain.StatusSuccess, "ok"); err != nil {
		t.Fatal(err)
	}
	var countBefore int64
	st.DB.Model(&domain.Callback{}).Where("instance_id = ?", ins.ID).Count(&countBefore)
	if err := insSvc.ReportProgress(ins.ID, ProgressUpdate{Progress: 90, NotifyCallback: true}); err != nil {
		t.Fatalf("终态后 ReportProgress 应静默返回 nil, got %v", err)
	}
	got, _ = insSvc.Get(ins.ID)
	if got.Progress != 100 {
		t.Fatalf("success 自动置 100 后不应被终态迟到进度覆盖, got %v", got.Progress)
	}
	var countAfter int64
	st.DB.Model(&domain.Callback{}).Where("instance_id = ?", ins.ID).Count(&countAfter)
	if countAfter != countBefore {
		t.Fatalf("终态后 ReportProgress 不应新增回调: before=%d after=%d", countBefore, countAfter)
	}
}

func TestInstanceReportStatusWithProgress(t *testing.T) {
	st, sch, il := newSvc(t)
	insSvc := NewInstanceService(st, sch, il, dispatch.NoopCallbackBuilder{})

	ins1 := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusWaitingReceive, TriggerTime: time.Now()}
	_ = st.Instance.Create(ins1)
	p := 12.3456
	m := "init"
	if err := insSvc.ReportStatusWithProgress(ins1.ID, domain.StatusRunning, "", &p, &m); err != nil {
		t.Fatal(err)
	}
	got1, _ := insSvc.Get(ins1.ID)
	if got1.Progress != 12.346 || got1.ProgressMessage != "init" {
		t.Fatalf("running 附带进度不符: %+v", got1)
	}
	// success 不传 progress 自动补 100
	if err := insSvc.ReportStatusWithProgress(ins1.ID, domain.StatusSuccess, "ok", nil, nil); err != nil {
		t.Fatal(err)
	}
	got1, _ = insSvc.Get(ins1.ID)
	if got1.Progress != 100 {
		t.Fatalf("success 未传 progress 应自动补 100, got %v", got1.Progress)
	}

	// failed 未传 progress 保留最后进度
	ins2 := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning, Progress: 45.5, TriggerTime: time.Now()}
	_ = st.Instance.Create(ins2)
	if err := insSvc.ReportStatusWithProgress(ins2.ID, domain.StatusFailed, "boom", nil, nil); err != nil {
		t.Fatal(err)
	}
	got2, _ := insSvc.Get(ins2.ID)
	if got2.Progress != 45.5 {
		t.Fatalf("failed 应保留最后进度 45.5, got %v", got2.Progress)
	}
}

func TestInstanceGetLatestByRootInApp(t *testing.T) {
	st, sch, il := newSvc(t)
	insSvc := NewInstanceService(st, sch, il, dispatch.NoopCallbackBuilder{})

	root := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusFailed, TriggerTime: time.Now()}
	_ = st.Instance.Create(root)
	child := &domain.Instance{JobID: 1, AppID: 1, Status: domain.StatusRunning, RetryIndex: 1, RootInstanceID: root.ID, TriggerTime: time.Now()}
	_ = st.Instance.Create(child)

	got, err := insSvc.GetLatestByRootInApp(1, root.ID)
	if err != nil || got.ID != child.ID {
		t.Fatalf("应返最新子实例 %d, got=%v err=%v", child.ID, got, err)
	}
	if _, err := insSvc.GetLatestByRootInApp(2, root.ID); !errors.Is(err, ErrInstanceNotFound) {
		t.Errorf("跨 app 应返 ErrInstanceNotFound, got %v", err)
	}
}

func TestJobUpdateValidatesCallbackURLWithoutScheduleChange(t *testing.T) {
	st, sch, _ := newSvc(t)
	appSvc, jobSvc := NewAppService(st), NewJobService(st, sch)
	app, _ := appSvc.Create("a", "p", 0)
	j := &domain.Job{AppID: app.ID, Name: "j", ScheduleKind: "api", Enabled: true}
	_ = jobSvc.Create(j)

	if err := jobSvc.Update(app.ID, j.ID, map[string]any{"callback_url": "ftp://bad"}); !errors.Is(err, ErrJobValidate) {
		t.Fatalf("单独更新非法 callback_url 应返 ErrJobValidate, got %v", err)
	}
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{"callback_url": "https://ok.example.com/hook"}); err != nil {
		t.Fatalf("合法 callback_url 应更新成功: %v", err)
	}
	if err := jobSvc.Update(app.ID, j.ID, map[string]any{"callback_url": ""}); err != nil {
		t.Fatalf("清空 callback_url 应允许: %v", err)
	}
}

func TestAuditRegressionDserviceFixes(t *testing.T) {
	st, sch, il := newSvc(t)
	appSvc := NewAppService(st)
	jobSvc := NewJobService(st, sch)
	insSvc := NewInstanceService(st, sch, il, dispatch.NoopCallbackBuilder{})

	app1, _ := appSvc.Create("app1", "pass1", 1)
	app2, _ := appSvc.Create("app2", "pass2", 1)
	// 重复 app_name 返回 ErrAppDuplicate
	if _, err := appSvc.Create("app1", "pass1", 1); !errors.Is(err, ErrAppDuplicate) {
		t.Fatalf("重复 app_name 应返 ErrAppDuplicate, got %v", err)
	}

	j := &domain.Job{AppID: app1.ID, Name: "j1", ScheduleKind: "api", RetryCount: 2, RetryIntervalSec: 1, Enabled: true}
	if err := jobSvc.Create(j); err != nil {
		t.Fatal(err)
	}
	// 跨 app 修改普通字段(callback_url)必须拒绝
	if err := jobSvc.Update(app2.ID, j.ID, map[string]any{"callback_url": "https://evil.example/hook"}); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("跨 app 修改 job 应返 ErrJobNotFound, got %v", err)
	}
	gotJob, _ := jobSvc.Get(app1.ID, j.ID)
	if gotJob.CallbackURL != "" {
		t.Fatalf("跨 app 修改不应污染原 job, got %q", gotJob.CallbackURL)
	}
	// 非调度字段更新也不能绕过校验
	if err := jobSvc.Update(app1.ID, j.ID, map[string]any{"name": ""}); !errors.Is(err, ErrJobValidate) {
		t.Fatalf("空 name 应返 ErrJobValidate, got %v", err)
	}
	if err := jobSvc.Update(app1.ID, j.ID, map[string]any{"timeout_sec": -1}); !errors.Is(err, ErrJobValidate) {
		t.Fatalf("负 timeout_sec 应返 ErrJobValidate, got %v", err)
	}

	// Stop/Cancel 不得覆盖已完成终态实例
	doneIns := &domain.Instance{JobID: j.ID, AppID: app1.ID, Status: domain.StatusSuccess, Result: "ok", TriggerTime: time.Now()}
	_ = st.Instance.Create(doneIns)
	if err := insSvc.Stop(doneIns.ID); err != nil {
		t.Fatal(err)
	}
	if err := insSvc.Cancel(doneIns.ID); err != nil {
		t.Fatal(err)
	}
	afterStop, _ := insSvc.Get(doneIns.ID)
	if afterStop.Status != domain.StatusSuccess || afterStop.Result != "ok" {
		t.Fatalf("Stop/Cancel 不应覆盖已终态实例, got status=%s result=%q", afterStop.Status, afterStop.Result)
	}

	// Worker 回报 failed 应自动安排重试(写 next_retry_time)
	runIns := &domain.Instance{JobID: j.ID, AppID: app1.ID, Status: domain.StatusRunning, TriggerTime: time.Now()}
	_ = st.Instance.Create(runIns)
	if err := insSvc.ReportStatus(runIns.ID, domain.StatusFailed, "worker boom"); err != nil {
		t.Fatal(err)
	}
	afterFail, _ := insSvc.Get(runIns.ID)
	if afterFail.NextRetryTime == nil {
		t.Fatal("worker 回报 failed 且有 RetryCount 余力时应设置 next_retry_time")
	}

	// 已存在 retry 子实例时 Retry 应拒绝重复排队
	_ = st.Instance.Create(&domain.Instance{JobID: j.ID, AppID: app1.ID, Status: domain.StatusQueued, RetryIndex: 1, RootInstanceID: runIns.ID, TriggerTime: time.Now()})
	if err := insSvc.Retry(runIns.ID); !errors.Is(err, ErrInstanceNotRetryable) {
		t.Fatalf("已存在 retry 子实例时 Retry 应返 ErrInstanceNotRetryable, got %v", err)
	}
}
