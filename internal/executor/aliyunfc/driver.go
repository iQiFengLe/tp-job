package aliyunfc

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"tp-job/internal/dispatch"
	"tp-job/internal/domain"
)

const (
	maxTargetAddrBytes      = 128
	maxErrorBodyBytes       = 512
	succeededCallbackGrace  = 15 * time.Second
	notFoundConsistencyWait = 60 * time.Second
	controlPlaneTimeout     = 15 * time.Second
	probeCacheMaxAge        = 24 * time.Hour
	probeCacheCleanupLimit  = 1024
)

var _ domain.ExecutorDriver = (*Driver)(nil)

// Option Driver 构造选项。
type Option func(*Driver)

// WithHTTPClient 注入自定义 HTTP 客户端（用于测试或自定义 Transport）。
func WithHTTPClient(c *http.Client) Option {
	return func(d *Driver) {
		if c != nil {
			d.client = c
		}
	}
}

// WithClock 注入自定义时钟（用于确定性测试节流与宽限窗口）。
func WithClock(fn func() time.Time) Option {
	return func(d *Driver) {
		if fn != nil {
			d.clock = fn
		}
	}
}

type probeEntry struct {
	checkedAt      time.Time
	nextAllowedAt  time.Time
	firstSucceeded time.Time
	result         domain.ProbeResult
}

// Driver 阿里云函数计算 FC 3.0 HTTP 异步任务执行器驱动。
type Driver struct {
	client *http.Client
	clock  func() time.Time

	mu          sync.Mutex
	probes      map[int64]probeEntry
	lastCleanup time.Time
}

// New 构造阿里云 FC 3.0 执行器驱动。
func New(opts ...Option) *Driver {
	d := &Driver{
		client: &http.Client{
			CheckRedirect: noRedirect,
		},
		clock:  time.Now,
		probes: make(map[int64]probeEntry),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(d)
		}
	}
	return d
}

func noRedirect(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

func (d *Driver) now() time.Time {
	if d.clock != nil {
		return d.clock()
	}
	return time.Now()
}

func (d *Driver) httpClientNoRedirect() *http.Client {
	if d.client == nil {
		return &http.Client{CheckRedirect: noRedirect}
	}
	// 浅拷贝确保始终禁止 3xx 重定向，不修改调用方传入实例
	cp := *d.client
	cp.CheckRedirect = noRedirect
	return &cp
}

// Meta 返回执行器元数据与默认 JSON5 模板。
func (d *Driver) Meta() domain.ExecutorMeta {
	return domain.ExecutorMeta{
		Type:           Type,
		DisplayName:    "阿里云函数计算 FC 3.0 (HTTP 异步任务)",
		Description:    "通过 FC 3.0 HTTP 触发器异步调用执行长时任务，支持主动探活与停止",
		ConfigRequired: true,
		ConfigTemplate: DefaultConfigTemplate,
	}
}

// UsesHeartbeatRegistry 阿里云 FC 为 Serverless 无心跳执行器，返回 false。
func (d *Driver) UsesHeartbeatRegistry() bool {
	return false
}

// PickTarget 解析配置并生成逻辑派发地址 aliyun-fc://{region}/{functionName}（截断 <=128 字节）。
func (d *Driver) PickTarget(job *domain.Job, ins *domain.Instance) (targetAddr, protocol string, ok bool) {
	if job == nil {
		return "", "", false
	}
	cfg, err := parseAndValidateConfig(job.ExecutorConfig)
	if err != nil {
		return "", "", false
	}
	addr := fmt.Sprintf("aliyun-fc://%s/%s", cfg.Region, cfg.FunctionName)
	return truncateUTF8Bytes(addr, maxTargetAddrBytes), Type, true
}

// Send 通过 FC 3.0 HTTP 触发器异步派发 PowerJobRunReq 载荷。
func (d *Driver) Send(ctx context.Context, targetAddr, protocol string, job *domain.Job, ins *domain.Instance) error {
	if job == nil || ins == nil {
		return errors.New("aliyun_fc: job 或 instance 不能为空")
	}
	cfg, err := parseAndValidateConfig(job.ExecutorConfig)
	if err != nil {
		return err
	}

	payload := dispatch.PowerJobRunReq{
		AllWorkerAddress: []string{targetAddr},
		JobID:            job.ID,
		InstanceId:       ins.ID,
		JobParams:        job.JobParams,
		InstanceParams:   ins.JobInstanceParams,
		ExecuteType:      job.ExecuteType,
		TimeExpression:   job.ScheduleExpr,
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("aliyun_fc: 序列化派发载荷失败: %w", err)
	}

	taskID := buildTaskID(cfg, ins.ID)
	reqCtx, cancel := context.WithTimeout(ctx, time.Duration(cfg.DispatchTimeoutSec)*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, cfg.TriggerURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("aliyun_fc: 构造触发请求失败: %w", err)
	}
	for k, v := range cfg.TriggerHeaders {
		req.Header.Set(k, v)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-fc-invocation-type", "Async")
	req.Header.Set("x-fc-async-task-id", taskID)

	if cfg.AuthType == "function" {
		if err := SignACS3(req, body, cfg.AccessKeyID, cfg.AccessKeySecret, d.now(), ""); err != nil {
			return fmt.Errorf("aliyun_fc: 触发请求签名失败: %w", err)
		}
	}

	resp, err := d.httpClientNoRedirect().Do(req)
	if err != nil {
		return fmt.Errorf("aliyun_fc: 触发 HTTP 请求失败: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}

	snippet := readErrorSnippet(resp.Body)
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return fmt.Errorf("aliyun_fc: 触发器返回重定向 %d(已禁止跟随)", resp.StatusCode)
	}
	if snippet != "" {
		return fmt.Errorf("aliyun_fc: 触发器返回非 2xx(%d): %s", resp.StatusCode, snippet)
	}
	return fmt.Errorf("aliyun_fc: 触发器返回非 2xx(%d)", resp.StatusCode)
}

type asyncTaskResponse struct {
	Status              string      `json:"status"`
	StartedTime         fcTimestamp `json:"startedTime"`
	EndTime             fcTimestamp `json:"endTime"`
	AlreadyRetriedTimes int64       `json:"alreadyRetriedTimes"`
	TaskErrorMessage    string      `json:"taskErrorMessage"`
}

// fcTimestamp 兼容 FC 3.0 毫秒整数时间戳、秒级时间戳及 RFC3339 字符串。
type fcTimestamp struct {
	time.Time
}

func (t *fcTimestamp) UnmarshalJSON(data []byte) error {
	raw := strings.TrimSpace(string(data))
	if raw == "" || raw == "null" || raw == `""` || raw == "0" {
		t.Time = time.Time{}
		return nil
	}
	if strings.HasPrefix(raw, `"`) {
		var s string
		if err := json.Unmarshal(data, &s); err != nil {
			return err
		}
		s = strings.TrimSpace(s)
		if s == "" {
			t.Time = time.Time{}
			return nil
		}
		if parsed, err := time.Parse(time.RFC3339Nano, s); err == nil {
			t.Time = parsed
			return nil
		}
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			t.Time = unixAuto(n)
			return nil
		}
		return nil
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		t.Time = unixAuto(n)
		return nil
	}
	return nil
}

func unixAuto(n int64) time.Time {
	if n <= 0 {
		return time.Time{}
	}
	if n >= 1e12 {
		return time.UnixMilli(n).UTC()
	}
	return time.Unix(n, 0).UTC()
}

// ProbeInstance 调 FC 3.0 GetAsyncTask 主动探活，内置每实例节流与 Succeeded 15s / 404 60s 宽限。
func (d *Driver) ProbeInstance(ctx context.Context, job *domain.Job, ins *domain.Instance) domain.ProbeResult {
	if job == nil || ins == nil {
		return domain.ProbeResult{State: domain.ProbeUnknown, Reason: "job 或 instance 为空"}
	}
	cfg, err := parseAndValidateConfig(job.ExecutorConfig)
	if err != nil {
		return domain.ProbeResult{State: domain.ProbeUnknown, Reason: fmt.Sprintf("配置解析失败: %v", err)}
	}

	now := d.now()
	pollInterval := time.Duration(cfg.PollIntervalSec) * time.Second

	// 检查节流缓存
	d.mu.Lock()
	d.cleanupProbesLocked(now)
	prev, hasPrev := d.probes[ins.ID]
	if hasPrev && now.Before(prev.nextAllowedAt) {
		res := prev.result
		d.mu.Unlock()
		return res
	}
	d.mu.Unlock()

	taskID := buildTaskID(cfg, ins.ID)
	apiURL := fmt.Sprintf("%s/2023-03-30/functions/%s/async-tasks/%s?qualifier=%s",
		cfg.APIEndpoint,
		url.PathEscape(cfg.FunctionName),
		url.PathEscape(taskID),
		url.QueryEscape(cfg.Qualifier),
	)

	reqCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		reqCtx, cancel = context.WithTimeout(ctx, controlPlaneTimeout)
		defer cancel()
	}

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, apiURL, nil)
	if err != nil {
		return domain.ProbeResult{State: domain.ProbeUnknown, Reason: fmt.Sprintf("构造 GetAsyncTask 请求失败: %v", err)}
	}
	req.Header.Set("x-acs-version", acs3Version)
	req.Header.Set("x-acs-action", "GetAsyncTask")
	if err := SignACS3(req, nil, cfg.AccessKeyID, cfg.AccessKeySecret, now, ""); err != nil {
		return domain.ProbeResult{State: domain.ProbeUnknown, Reason: fmt.Sprintf("GetAsyncTask 签名失败: %v", err)}
	}

	resp, err := d.httpClientNoRedirect().Do(req)
	if err != nil {
		res := domain.ProbeResult{State: domain.ProbeUnknown, Reason: fmt.Sprintf("GetAsyncTask 请求失败: %v", err)}
		d.recordProbe(ins.ID, now, now.Add(pollInterval), time.Time{}, res)
		return res
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode == http.StatusNotFound {
		refTime := instanceRefTime(ins)
		if refTime.IsZero() || now.Sub(refTime) <= notFoundConsistencyWait {
			res := domain.ProbeResult{State: domain.ProbeUnknown, Reason: "FC 异步任务暂未查到(404)，等待最终一致性"}
			nextAt := now.Add(pollInterval)
			if !refTime.IsZero() {
				if graceEnd := refTime.Add(notFoundConsistencyWait + time.Nanosecond); graceEnd.Before(nextAt) {
					nextAt = graceEnd
				}
			}
			d.recordProbe(ins.ID, now, nextAt, time.Time{}, res)
			return res
		}
		res := domain.ProbeResult{State: domain.ProbeFailed, Reason: "FC 异步任务不存在(404)且已超过 60s 宽限"}
		d.deleteProbe(ins.ID)
		return res
	}

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		snippet := readErrorSnippet(resp.Body)
		reason := fmt.Sprintf("GetAsyncTask 返回异常状态码 %d", resp.StatusCode)
		if snippet != "" {
			reason += ": " + snippet
		}
		res := domain.ProbeResult{State: domain.ProbeUnknown, Reason: reason}
		d.recordProbe(ins.ID, now, now.Add(pollInterval), time.Time{}, res)
		return res
	}

	var task asyncTaskResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&task); err != nil {
		res := domain.ProbeResult{State: domain.ProbeUnknown, Reason: fmt.Sprintf("解析 GetAsyncTask 响应失败: %v", err)}
		d.recordProbe(ins.ID, now, now.Add(pollInterval), time.Time{}, res)
		return res
	}

	switch task.Status {
	case "Enqueued", "Dequeued", "Running", "Retrying", "Stopping":
		res := domain.ProbeResult{State: domain.ProbeAlive}
		d.recordProbe(ins.ID, now, now.Add(pollInterval), time.Time{}, res)
		return res

	case "Failed", "Expired", "Invalid":
		reason := fmt.Sprintf("FC 异步任务状态异常(%s)", task.Status)
		if msg := strings.TrimSpace(task.TaskErrorMessage); msg != "" {
			reason += ": " + msg
		}
		res := domain.ProbeResult{State: domain.ProbeFailed, Reason: reason}
		d.deleteProbe(ins.ID)
		return res

	case "Stopped":
		res := domain.ProbeResult{State: domain.ProbeStopped, Reason: "FC 异步任务已被停止(Stopped)"}
		d.deleteProbe(ins.ID)
		return res

	case "Succeeded":
		endTime := task.EndTime.Time
		firstSucc := prev.firstSucceeded
		if endTime.IsZero() {
			if firstSucc.IsZero() {
				firstSucc = now
			}
			endTime = firstSucc
		}
		if now.Sub(endTime) <= succeededCallbackGrace {
			res := domain.ProbeResult{State: domain.ProbeAlive}
			nextAt := now.Add(pollInterval)
			if graceEnd := endTime.Add(succeededCallbackGrace + time.Nanosecond); graceEnd.Before(nextAt) {
				nextAt = graceEnd
			}
			d.recordProbe(ins.ID, now, nextAt, firstSucc, res)
			return res
		}
		res := domain.ProbeResult{
			State:  domain.ProbeFailed,
			Reason: "FC 任务已结束(Succeeded)，但 worker 未回报终态",
		}
		d.deleteProbe(ins.ID)
		return res

	default:
		res := domain.ProbeResult{
			State:  domain.ProbeUnknown,
			Reason: fmt.Sprintf("FC 异步任务返回未知状态: %q", task.Status),
		}
		d.recordProbe(ins.ID, now, now.Add(pollInterval), time.Time{}, res)
		return res
	}
}

// Stop 调用 FC 3.0 StopAsyncTask 终止运行中的异步任务；2xx 与 404 均视为幂等成功。
func (d *Driver) Stop(ctx context.Context, job *domain.Job, ins *domain.Instance) error {
	if job == nil || ins == nil {
		return errors.New("aliyun_fc: job 或 instance 不能为空")
	}
	cfg, err := parseAndValidateConfig(job.ExecutorConfig)
	if err != nil {
		return err
	}

	taskID := buildTaskID(cfg, ins.ID)
	apiURL := fmt.Sprintf("%s/2023-03-30/functions/%s/async-tasks/%s/stop?qualifier=%s",
		cfg.APIEndpoint,
		url.PathEscape(cfg.FunctionName),
		url.PathEscape(taskID),
		url.QueryEscape(cfg.Qualifier),
	)

	reqCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		reqCtx, cancel = context.WithTimeout(ctx, controlPlaneTimeout)
		defer cancel()
	}

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, apiURL, nil)
	if err != nil {
		return fmt.Errorf("aliyun_fc: 构造 StopAsyncTask 请求失败: %w", err)
	}
	req.Header.Set("x-acs-version", acs3Version)
	req.Header.Set("x-acs-action", "StopAsyncTask")
	if err := SignACS3(req, nil, cfg.AccessKeyID, cfg.AccessKeySecret, d.now(), ""); err != nil {
		return fmt.Errorf("aliyun_fc: StopAsyncTask 签名失败: %w", err)
	}

	resp, err := d.httpClientNoRedirect().Do(req)
	if err != nil {
		return fmt.Errorf("aliyun_fc: StopAsyncTask 请求失败: %w", err)
	}
	defer drainAndClose(resp.Body)

	if (resp.StatusCode >= 200 && resp.StatusCode < 300) || resp.StatusCode == http.StatusNotFound {
		d.deleteProbe(ins.ID)
		return nil
	}

	snippet := readErrorSnippet(resp.Body)
	if snippet != "" {
		return fmt.Errorf("aliyun_fc: StopAsyncTask 返回异常(%d): %s", resp.StatusCode, snippet)
	}
	return fmt.Errorf("aliyun_fc: StopAsyncTask 返回异常(%d)", resp.StatusCode)
}

func (d *Driver) recordProbe(insID int64, now, nextAllowed, firstSucc time.Time, res domain.ProbeResult) {
	d.mu.Lock()
	d.probes[insID] = probeEntry{
		checkedAt:      now,
		nextAllowedAt:  nextAllowed,
		firstSucceeded: firstSucc,
		result:         res,
	}
	d.mu.Unlock()
}

func (d *Driver) deleteProbe(insID int64) {
	d.mu.Lock()
	delete(d.probes, insID)
	d.mu.Unlock()
}

func (d *Driver) cleanupProbesLocked(now time.Time) {
	if len(d.probes) < probeCacheCleanupLimit && !d.lastCleanup.IsZero() && now.Sub(d.lastCleanup) < 10*time.Minute {
		return
	}
	for id, entry := range d.probes {
		if now.Sub(entry.checkedAt) > probeCacheMaxAge {
			delete(d.probes, id)
		}
	}
	d.lastCleanup = now
}

func buildTaskID(cfg *Config, insID int64) string {
	return fmt.Sprintf("%s-%d", cfg.TaskIDPrefix, insID)
}

func instanceRefTime(ins *domain.Instance) time.Time {
	if ins.StartTime != nil && !ins.StartTime.IsZero() {
		return *ins.StartTime
	}
	if !ins.TriggerTime.IsZero() {
		return ins.TriggerTime
	}
	return ins.CreatedAt
}

func truncateUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes]
}

func drainAndClose(body io.ReadCloser) {
	if body == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 1<<20))
	_ = body.Close()
}

func readErrorSnippet(body io.Reader) string {
	if body == nil {
		return ""
	}
	b, _ := io.ReadAll(io.LimitReader(body, maxErrorBodyBytes))
	return strings.TrimSpace(string(b))
}
