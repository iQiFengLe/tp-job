// OpenAPI 兼容层(/openApi/*):对齐原版 PowerJob server 的 OpenAPIController,
// 让原对接 PowerJob 的业务客户端(自研 HTTP 调用)零改动接入 tp-job。
//
// 覆盖 PowerJob OpenAPI 的 App/Job/Instance 区端点(路径/DTO 对齐 powerjob-common):原版 18 个 +
// tp-job 扩展 setInstancePriority(调整 queued 实例优先级,原版 PowerJob OpenAPI 无此能力)。
// Workflow/WorkflowInstance 区(13 个)因 tp-job 无工作流模型,未实现。不支持官方 Java SDK。
//
// 鉴权对齐 PowerJob OpenAPI 默认信任 + 本项目"靠网络隔离"约定(业务客户端普遍不带 token 直连);
// 生产隔离由部署侧保证(网络层白名单/限流,勿暴露公网)。
package powerjob

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"tp-job/internal/domain"
	"tp-job/internal/dservice"
	"tp-job/internal/repository"
)

// OpenApiDeps OpenAPI 依赖。Store 供 fetchAllJob/queryJob/queryInstance 等灵活查询。
type OpenApiDeps struct {
	Jobs      *dservice.JobService
	Instances *dservice.InstanceService
	Apps      *dservice.AppService
	Store     *repository.Store
	Executors domain.ExecutorManager
}

// RegisterOpenApi 挂载 /openApi/*(路径对齐 PowerJob OpenAPIConstant.WEB_PATH="/openApi")。
func RegisterOpenApi(r *gin.RouterGroup, d OpenApiDeps) {
	// App
	r.POST("/assert", d.assertApp)
	// Job
	r.POST("/saveJob", d.saveJob)
	r.POST("/copyJob", d.copyJob)
	r.POST("/exportJob", d.exportJob)
	r.POST("/fetchJob", d.fetchJob)
	r.POST("/fetchAllJob", d.fetchAllJob)
	r.POST("/queryJob", d.queryJob)
	r.POST("/deleteJob", d.deleteJob)
	r.POST("/disableJob", d.disableJob)
	r.POST("/enableJob", d.enableJob)
	r.POST("/runJob", d.runJob)
	r.POST("/runJob2", d.runJob2)
	// Instance
	r.POST("/stopInstance", d.stopInstance)
	r.POST("/cancelInstance", d.cancelInstance)
	r.POST("/retryInstance", d.retryInstance)
	r.POST("/setInstancePriority", d.setInstancePriority) // tp-job 扩展(原版 PowerJob 无)
	r.POST("/fetchInstanceStatus", d.fetchInstanceStatus)
	r.POST("/fetchInstanceInfo", d.fetchInstanceInfo)
	r.POST("/queryInstance", d.queryInstance)
}

// PowerResultDTO 对齐 PowerJob PowerResultDTO:ResultDTO + code(runJob2 用)。
type PowerResultDTO struct {
	Success bool   `json:"success"`
	Data    any    `json:"data,omitempty"`
	Message string `json:"message,omitempty"`
	Code    string `json:"code,omitempty"`
}

func PowerResultOK(data any) PowerResultDTO { return PowerResultDTO{Success: true, Data: data} }
func PowerResultFail(msg string) PowerResultDTO {
	return PowerResultDTO{Success: false, Message: msg}
}

// ===== PowerJob DTO(字段名/类型对齐 powerjob-common response) =====

// JobInfoDTO 对齐 tech.powerjob.common.response.JobInfoDTO。tp-job 无的概念(processor/logConfig 等)省略或零值。
type JobInfoDTO struct {
	ID                 int64  `json:"id"`
	JobName            string `json:"jobName"`
	JobDescription     string `json:"jobDescription,omitempty"`
	AppID              int64  `json:"appId"`
	JobParams          string `json:"jobParams,omitempty"`
	TimeExpressionType int    `json:"timeExpressionType,omitempty"` // 1 API/2 CRON/3 FIX_RATE/4 FIX_DELAY
	TimeExpression     string `json:"timeExpression,omitempty"`
	ExecuteType        int    `json:"executeType,omitempty"`   // tp-job PowerJob 兼容字段，固定 1 STANDALONE
	ProcessorType      int    `json:"processorType,omitempty"` // 占位 1(JAVA)
	ProcessorInfo      string `json:"processorInfo,omitempty"`
	ExecutorType       string `json:"executorType,omitempty"`   // tp-job 执行器类型("http" / "aliyun_fc")
	ExecutorConfig     string `json:"executorConfig,omitempty"` // 脱敏后的执行器 JSON5 配置(未装配 Executors 时不输出)
	MaxInstanceNum     int    `json:"maxInstanceNum,omitempty"`
	Concurrency        int    `json:"concurrency,omitempty"`
	MaxWaitSeconds     int    `json:"maxWaitSeconds,omitempty"`
	InstanceTimeLimit  int64  `json:"instanceTimeLimit,omitempty"` // ms
	InstanceRetryNum   int    `json:"instanceRetryNum,omitempty"`
	RetryIntervalSec   int    `json:"retryIntervalSec,omitempty"`
	RetryJitter        string `json:"retryJitter,omitempty"`
	RetryMaxBackoffSec int    `json:"retryMaxBackoffSec,omitempty"`
	DefaultPriority    int    `json:"defaultPriority,omitempty"`
	Status             int    `json:"status,omitempty"`          // 1 正常 / 2 停止
	NextTriggerTime    int64  `json:"nextTriggerTime,omitempty"` // ms
	StartTime          int64  `json:"startTime,omitempty"`       // ms 生效起始
	EndTime            int64  `json:"endTime,omitempty"`         // ms 生效截止
	Tag                string            `json:"tag,omitempty"`
	CallbackURL        string            `json:"callbackUrl,omitempty"`
	CallbackHeaders    map[string]string `json:"callbackHeaders,omitempty"`
	GmtCreate          int64             `json:"gmtCreate,omitempty"`   // ms
	GmtModified        int64             `json:"gmtModified,omitempty"` // ms
}

// InstanceInfoDTO 对齐 tech.powerjob.common.response.InstanceInfoDTO(扩展 rootInstanceId / progress / progressMessage)。
type InstanceInfoDTO struct {
	JobID               int64   `json:"jobId"`
	AppID               int64   `json:"appId"`
	InstanceID          int64   `json:"instanceId"`
	RootInstanceID      int64   `json:"rootInstanceId,omitempty"`
	JobParams           string  `json:"jobParams,omitempty"`
	InstanceParams      string  `json:"instanceParams,omitempty"`
	Status              int     `json:"status"` // PowerJob 数字码
	Progress            float64 `json:"progress"`
	ProgressMessage     string  `json:"progressMessage,omitempty"`
	Result              string  `json:"result,omitempty"`
	ExpectedTriggerTime int64   `json:"expectedTriggerTime,omitempty"` // ms
	ActualTriggerTime   int64   `json:"actualTriggerTime,omitempty"`   // ms
	FinishedTime        int64   `json:"finishedTime,omitempty"`        // ms
	TaskTrackerAddress  string  `json:"taskTrackerAddress,omitempty"`
	RunningTimes        int64   `json:"runningTimes,omitempty"`
	GmtCreate           int64   `json:"gmtCreate,omitempty"`
	GmtModified         int64   `json:"gmtModified,omitempty"`
}

// TimeExprType 兼容 PowerJob timeExpressionType:原版客户端按枚举名发字符串("CRON"/"FIXED_DELAY"),
// 也有按数字 code 发的;两者皆收,内部统一存数字 code。
// 1 API / 2 CRON / 3 FIXED_RATE / 4 FIXED_DELAY / 5 WORKFLOW(对齐 tech.powerjob.common.enums.TimeExpressionType)。
type TimeExprType int

func (t *TimeExprType) UnmarshalJSON(data []byte) error {
	s := strings.TrimSpace(string(data))
	if s == "" || s == "null" {
		return nil
	}
	if s[0] == '"' { // 字符串:原版枚举名(大小写不敏感)
		var name string
		if err := json.Unmarshal([]byte(s), &name); err != nil {
			return err
		}
		switch strings.ToUpper(strings.TrimSpace(name)) {
		case "API":
			*t = 1
		case "CRON":
			*t = 2
		case "FIXED_RATE":
			*t = 3
		case "FIXED_DELAY":
			*t = 4
		case "WORKFLOW":
			*t = 5
		default:
			return fmt.Errorf("timeExpressionType 枚举名非法: %q", name)
		}
		return nil
	}
	// 数字 code
	n, err := strconv.Atoi(s)
	if err != nil {
		return fmt.Errorf("timeExpressionType 非法: %s", s)
	}
	*t = TimeExprType(n)
	return nil
}

// timeExprCode nil 安全取 code;未提供 → 0(API)。
func timeExprCode(p *TimeExprType) int {
	if p == nil {
		return 0
	}
	return int(*p)
}

// SaveJobReq 对齐 SaveJobInfoRequest(指针字段区分未提供/零值)。tp-job 仅消费能存储的子集。
type SaveJobReq struct {
	ID                 *int64        `json:"id,omitempty"`
	JobName            *string       `json:"jobName,omitempty"`
	JobDescription     *string       `json:"jobDescription,omitempty"`
	AppID              *int64        `json:"appId,omitempty"`
	JobParams          *string       `json:"jobParams,omitempty"`
	TimeExpressionType *TimeExprType `json:"timeExpressionType,omitempty"`
	TimeExpression     *string       `json:"timeExpression,omitempty"`
	StartTime          *int64        `json:"startTime,omitempty"` // ms 生效起始
	EndTime            *int64        `json:"endTime,omitempty"`   // ms 生效截止
	Concurrency        *int          `json:"concurrency,omitempty"`
	InstanceTimeLimit  *int64        `json:"instanceTimeLimit,omitempty"`
	InstanceRetryNum   *int          `json:"instanceRetryNum,omitempty"`
	Enable             *bool                 `json:"enable,omitempty"`
	Tag                *string               `json:"tag,omitempty"`
	CallbackURL        *string               `json:"callbackUrl,omitempty"`
	CallbackHeaders    *domain.StrictHeaders `json:"callbackHeaders,omitempty"`
	ExecutorType       *string               `json:"executorType,omitempty"`
	ExecutorConfig     *string               `json:"executorConfig,omitempty"`
	MaxWaitSeconds     *int                  `json:"maxWaitSeconds,omitempty"`
	RetryIntervalSec   *int                  `json:"retryIntervalSec,omitempty"`
	RetryJitter        *string               `json:"retryJitter,omitempty"`
	RetryMaxBackoffSec *int                  `json:"retryMaxBackoffSec,omitempty"`
	DefaultPriority    *int                  `json:"defaultPriority,omitempty"`
}

// RunJobReq 对齐 RunJobRequest(runJob2 body,扩展 callbackHeaders)。
type RunJobReq struct {
	JobID           *int64               `json:"jobId,omitempty"`
	InstanceParams  string               `json:"instanceParams,omitempty"`
	Delay           *int64               `json:"delay,omitempty"`
	AppID           *int64               `json:"appId,omitempty"`
	CallbackHeaders domain.StrictHeaders `json:"callbackHeaders,omitempty"`
}

// JobInfoQuery 对齐 tech.powerjob.common.request.query.JobInfoQuery(实现其常用子集)。
type JobInfoQuery struct {
	AppID       *int64  `json:"appId,omitempty"`
	IDEq        *int64  `json:"idEq,omitempty"`
	JobNameEq   *string `json:"jobNameEq,omitempty"`
	JobNameLike *string `json:"jobNameLike,omitempty"`
	TagEq       *string `json:"tagEq,omitempty"`
}

// InstancePageQuery 对齐 InstancePageQuery(+PowerPageQuery 的 index/pageSize,扩展 rootInstanceIdEq / latestOnly)。
type InstancePageQuery struct {
	AppID            *int64 `json:"appId,omitempty"`
	Index            int    `json:"index,omitempty"`
	PageSize         int    `json:"pageSize,omitempty"`
	InstanceIDEq     *int64 `json:"instanceIdEq,omitempty"`
	RootInstanceIDEq *int64 `json:"rootInstanceIdEq,omitempty"`
	LatestOnly       bool   `json:"latestOnly,omitempty"`
	JobIDEq          *int64 `json:"jobIdEq,omitempty"`
	StatusIn         []int  `json:"statusIn,omitempty"`
}

// PageResult 对齐 tech.powerjob.common.response.PageResult。
type PageResult struct {
	Index      int   `json:"index"`
	PageSize   int   `json:"pageSize"`
	TotalPages int   `json:"totalPages"`
	TotalItems int64 `json:"totalItems"`
	Data       any   `json:"data"`
}

// ===== 翻译 =====

// scheduleKindToWire domain.ScheduleKind → PowerJob TimeExpressionType.v。
func scheduleKindToWire(k string) int {
	switch k {
	case "cron":
		return 2
	case "fix_rate":
		return 3
	case "fix_delay":
		return 4
	default: // api / run_at / delay → API(一次性)
		return 1
	}
}

func wireToScheduleKind(t int) string {
	switch t {
	case 2:
		return "cron"
	case 3:
		return "fix_rate"
	case 4:
		return "fix_delay"
	default:
		return "api"
	}
}

func ms(t *time.Time) int64 {
	if t == nil {
		return 0
	}
	return t.UnixMilli()
}

// msToTimePtr 毫秒时间戳 → *time.Time;nil/非正 → nil(无界)。
func msToTimePtr(v *int64) *time.Time {
	if v == nil || *v <= 0 {
		return nil
	}
	t := time.UnixMilli(*v)
	return &t
}

func jobToDTO(j *domain.Job) JobInfoDTO {
	return jobToDTOWithExecutor(j, nil)
}

// jobToDTOWithExecutor 构造对外展示的 JobInfoDTO，并通过 ExecutorManager 对 executorConfig 统一脱敏。
// mgr 为 nil 时不透出非空存储配置，防止密文或敏感明文泄露。
func jobToDTOWithExecutor(j *domain.Job, mgr domain.ExecutorManager) JobInfoDTO {
	status := 2
	if j.Enabled {
		status = 1
	}
	execType := j.ExecuteType
	if execType == "" {
		execType = "http"
	}
	var execConfig string
	if mgr != nil {
		execConfig = mgr.SanitizeStoredConfig(execType, j.ExecutorConfig)
	}
	opts := j.ParseOptions()
	return JobInfoDTO{
		ID: j.ID, JobName: j.Name, JobDescription: j.Description, AppID: j.AppID, JobParams: j.JobParams,
		TimeExpressionType: scheduleKindToWire(j.ScheduleKind),
		TimeExpression:     j.ScheduleExpr,
		ExecuteType:        1, ProcessorType: 1,
		ExecutorType:       execType,
		ExecutorConfig:     execConfig,
		MaxInstanceNum:     j.MaxConcurrency,
		Concurrency:        j.MaxConcurrency,
		MaxWaitSeconds:     j.MaxWaitSeconds,
		InstanceTimeLimit:  int64(j.TimeoutSec) * 1000,
		InstanceRetryNum:   j.RetryCount,
		RetryIntervalSec:   j.RetryIntervalSec,
		RetryJitter:        opts.RetryJitter,
		RetryMaxBackoffSec: opts.RetryMaxBackoffSec,
		DefaultPriority:    j.DefaultPriority,
		Status:             status,
		NextTriggerTime:    ms(j.NextRunTime),
		StartTime:          ms(j.StartTime),
		EndTime:            ms(j.EndTime),
		Tag:                j.Tag,
		CallbackURL:        j.CallbackURL,
		CallbackHeaders:    opts.CallbackHeaders,
		GmtCreate:          j.CreatedAt.UnixMilli(),
		GmtModified:        j.UpdatedAt.UnixMilli(),
	}
}

func instanceToDTO(ins *domain.Instance, jobParams string) InstanceInfoDTO {
	return InstanceInfoDTO{
		JobID: ins.JobID, AppID: ins.AppID, InstanceID: ins.ID,
		RootInstanceID:      domain.RootOf(ins),
		JobParams:           jobParams,
		InstanceParams:      ins.JobInstanceParams,
		Status:              DomainToWire(ins.Status),
		Progress:            ins.Progress,
		ProgressMessage:     ins.ProgressMessage,
		Result:              ins.Result,
		ExpectedTriggerTime: ms(&ins.TriggerTime),
		ActualTriggerTime:   ms(ins.StartTime),
		FinishedTime:        ms(ins.EndTime),
		TaskTrackerAddress:  ins.WorkerAddress,
		RunningTimes:        int64(ins.RetryIndex + 1),
		GmtCreate:           ins.CreatedAt.UnixMilli(),
		GmtModified:         ins.UpdatedAt.UnixMilli(),
	}
}

// ===== helpers =====

func formInt64(c *gin.Context, key string) int64 {
	v := c.PostForm(key)
	if v == "" {
		v = c.Query(key)
	}
	n, _ := strconv.ParseInt(v, 10, 64)
	return n
}

func formString(c *gin.Context, key string) string {
	v := c.PostForm(key)
	if v == "" {
		v = c.Query(key)
	}
	return v
}

// appIDFrom 取 appId:优先 JSON body 的 appId,回退 header X-POWERJOB-APP-ID,再回退 form appId。
func appIDFrom(c *gin.Context, jsonAppID *int64) int64 {
	if jsonAppID != nil && *jsonAppID > 0 {
		return *jsonAppID
	}
	if h := c.GetHeader("X-POWERJOB-APP-ID"); h != "" {
		if n, err := strconv.ParseInt(h, 10, 64); err == nil && n > 0 {
			return n
		}
	}
	return formInt64(c, "appId")
}

// jobBelongToApp 越权防护:job 必须属于 app(对齐 PowerJob checkJobIdValid)。
func (d OpenApiDeps) jobBelongToApp(jobID, appID int64) (*domain.Job, error) {
	if appID <= 0 || jobID <= 0 {
		return nil, errors.New("appId / jobId 非法")
	}
	return d.Jobs.Get(appID, jobID) // JobStore.Get 带 app_id 过滤
}

// instanceBelongToApp 越权防护(尽力而为):PowerJob OpenAPI 的 instance 操作客户端传统上只带
// instanceId(全局唯一)、不带 appId,故此处不强制 appId;仅当请求带了 appId(header/form)时校验
// 实例归属,不带则放行(对齐 PowerJob,生产隔离靠网络隔离)。返回实例供 fetch* 端点直接复用。
func (d OpenApiDeps) instanceBelongToApp(c *gin.Context, instanceID int64) (*domain.Instance, error) {
	ins, err := d.Instances.Get(instanceID)
	if err != nil {
		return nil, errors.New("实例不存在")
	}
	if appID := appIDFrom(c, nil); appID > 0 && ins.AppID != appID {
		return nil, errors.New("实例不属于该 app")
	}
	return ins, nil
}

// ===== App =====

// assertApp POST /openApi/assert(appName[,password]) → ResultDTO<Long>(appId)。对齐 PowerJob assertAppName。
func (d OpenApiDeps) assertApp(c *gin.Context) {
	appName := formString(c, "appName")
	if appName == "" {
		c.JSON(http.StatusOK, ResultFail("appName 不能为空"))
		return
	}
	app, err := d.Apps.GetByName(appName)
	if err != nil {
		c.JSON(http.StatusOK, ResultFail("app("+appName+")未注册"))
		return
	}
	if app.Status != 1 {
		c.JSON(http.StatusOK, ResultFail("app("+appName+")已禁用"))
		return
	}
	c.JSON(http.StatusOK, ResultOK(app.ID))
}

// ===== Job =====

func (d OpenApiDeps) fetchJob(c *gin.Context) {
	job, err := d.jobBelongToApp(formInt64(c, "jobId"), appIDFrom(c, nil))
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(jobToDTOWithExecutor(job, d.Executors)))
}

func (d OpenApiDeps) fetchAllJob(c *gin.Context) {
	appID := appIDFrom(c, nil)
	if appID <= 0 {
		c.JSON(http.StatusOK, ResultFail("appId 非法"))
		return
	}
	jobs, _, err := d.Jobs.List(appID, 1, 100000)
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	out := make([]JobInfoDTO, 0, len(jobs))
	for i := range jobs {
		out = append(out, jobToDTOWithExecutor(&jobs[i], d.Executors))
	}
	c.JSON(http.StatusOK, ResultOK(out))
}

func (d OpenApiDeps) queryJob(c *gin.Context) {
	var q JobInfoQuery
	if err := c.ShouldBindJSON(&q); err != nil && !errors.Is(err, io.EOF) {
		c.JSON(http.StatusOK, ResultFail("参数解析失败: "+err.Error()))
		return
	}
	db := d.Store.DB.Model(&domain.Job{})
	if appID := appIDFrom(c, q.AppID); appID > 0 { // 尽力而为:客户端带 appId(JSON/Header/form)才过滤
		db = db.Where("app_id = ?", appID)
	}
	if q.IDEq != nil {
		db = db.Where("id = ?", *q.IDEq)
	}
	if q.JobNameEq != nil {
		db = db.Where("name = ?", *q.JobNameEq)
	}
	if q.JobNameLike != nil && *q.JobNameLike != "" {
		db = db.Where("name LIKE ?", "%"+*q.JobNameLike+"%")
	}
	if q.TagEq != nil {
		db = db.Where("tag = ?", *q.TagEq)
	}
	var jobs []domain.Job
	if err := db.Order("id DESC").Limit(1000).Find(&jobs).Error; err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	out := make([]JobInfoDTO, 0, len(jobs))
	for i := range jobs {
		out = append(out, jobToDTOWithExecutor(&jobs[i], d.Executors))
	}
	c.JSON(http.StatusOK, ResultOK(out))
}

func (d OpenApiDeps) saveJob(c *gin.Context) {
	var r SaveJobReq
	if err := c.ShouldBindJSON(&r); err != nil {
		c.JSON(http.StatusOK, ResultFail("参数解析失败: "+err.Error()))
		return
	}
	appID := appIDFrom(c, r.AppID)
	if appID <= 0 {
		c.JSON(http.StatusOK, ResultFail("appId 非法"))
		return
	}
	if r.ID != nil && *r.ID > 0 {
		// 更新前校验 job 归属 app:Jobs.Update 仅在 schedule 字段变化时经 Get 带 app_id 校验,
		// 改非 schedule 字段(name/params/tag/concurrency/retry 等)会直达 JobStore.Update(只按 id)——
		// 此处补齐,防 app A 客户端越权改 app B 的 job。
		if _, err := d.jobBelongToApp(*r.ID, appID); err != nil {
			c.JSON(http.StatusOK, ResultFail(err.Error()))
			return
		}
		// 更新:请求非 nil 字段转 fields(对齐 PowerJob saveJob 全量保存语义的子集)
		fields := map[string]any{}
		if r.JobName != nil {
			fields["name"] = *r.JobName
		}
		if r.JobParams != nil {
			fields["job_params"] = *r.JobParams
		}
		if r.JobDescription != nil {
			fields["description"] = *r.JobDescription
		}
		if r.TimeExpressionType != nil {
			fields["schedule_kind"] = wireToScheduleKind(timeExprCode(r.TimeExpressionType))
		}
		if r.TimeExpression != nil {
			fields["schedule_expr"] = *r.TimeExpression
		}
		if r.Concurrency != nil && *r.Concurrency > 0 {
			fields["max_concurrency"] = *r.Concurrency
		}
		if r.InstanceTimeLimit != nil {
			fields["timeout_sec"] = *r.InstanceTimeLimit / 1000
		}
		if r.InstanceRetryNum != nil {
			fields["retry_count"] = *r.InstanceRetryNum
		}
		if r.Enable != nil {
			fields["enabled"] = *r.Enable
		}
		if r.Tag != nil {
			fields["tag"] = *r.Tag
		}
		if r.StartTime != nil {
			fields["start_time"] = msToTimePtr(r.StartTime)
		}
		if r.EndTime != nil {
			fields["end_time"] = msToTimePtr(r.EndTime)
		}
		if r.CallbackURL != nil {
			fields["callback_url"] = *r.CallbackURL
		}
		if r.CallbackHeaders != nil {
			fields["callback_headers"] = map[string]string(*r.CallbackHeaders)
		}
		if r.ExecutorType != nil {
			fields["execute_type"] = strings.TrimSpace(*r.ExecutorType)
		}
		if r.ExecutorConfig != nil {
			fields["executor_config"] = *r.ExecutorConfig
		}
		if r.MaxWaitSeconds != nil {
			fields["max_wait_seconds"] = *r.MaxWaitSeconds
		}
		if r.RetryIntervalSec != nil {
			fields["retry_interval_sec"] = *r.RetryIntervalSec
		}
		if r.RetryJitter != nil {
			fields["retry_jitter"] = *r.RetryJitter
		}
		if r.RetryMaxBackoffSec != nil {
			fields["retry_max_backoff_sec"] = *r.RetryMaxBackoffSec
		}
		if r.DefaultPriority != nil {
			fields["default_priority"] = *r.DefaultPriority
		}
		if err := d.Jobs.Update(appID, *r.ID, fields); err != nil {
			c.JSON(http.StatusOK, ResultFail(err.Error()))
			return
		}
		c.JSON(http.StatusOK, ResultOK(*r.ID))
		return
	}
	// 创建
	name := strOrDefault(r.JobName)
	if name == "" {
		c.JSON(http.StatusOK, ResultFail("jobName 不能为空"))
		return
	}
	// 表达式与类型必须配对:漏传 timeExpressionType 会落到 api,cron/fix_rate 表达式被静默忽略、
	// 创建出永不自动调度的 job,客户端无错误反馈。
	if r.TimeExpression != nil && *r.TimeExpression != "" && (r.TimeExpressionType == nil || timeExprCode(r.TimeExpressionType) <= 0) {
		c.JSON(http.StatusOK, ResultFail("提供 timeExpression 时必须同时指定 timeExpressionType"))
		return
	}
	execType := strings.TrimSpace(strOrDefault(r.ExecutorType))
	if execType == "" {
		execType = "http"
	}
	var opts domain.JobOptions
	if r.CallbackHeaders != nil && len(*r.CallbackHeaders) > 0 {
		opts.CallbackHeaders = map[string]string(*r.CallbackHeaders)
	}
	if r.RetryJitter != nil {
		opts.RetryJitter = *r.RetryJitter
	}
	if r.RetryMaxBackoffSec != nil {
		opts.RetryMaxBackoffSec = *r.RetryMaxBackoffSec
	}
	job := &domain.Job{
		AppID: appID, Name: name, ExecuteType: execType,
		ExecutorConfig:   strOrDefault(r.ExecutorConfig),
		JobParams:        strOrDefault(r.JobParams),
		Description:      strOrDefault(r.JobDescription),
		Tag:              strOrDefault(r.Tag),
		CallbackURL:      strOrDefault(r.CallbackURL),
		Options:          opts.JSON(),
		TimeoutSec:       int(int64Val(r.InstanceTimeLimit) / 1000),
		ScheduleKind:     wireToScheduleKind(timeExprCode(r.TimeExpressionType)),
		ScheduleExpr:     strOrDefault(r.TimeExpression),
		StartTime:        msToTimePtr(r.StartTime),
		EndTime:          msToTimePtr(r.EndTime),
		MaxConcurrency:   intOrDefault(r.Concurrency, 1),
		MaxWaitSeconds:   intVal(r.MaxWaitSeconds),
		RetryCount:       intVal(r.InstanceRetryNum),
		RetryIntervalSec: intVal(r.RetryIntervalSec),
		DefaultPriority:  intVal(r.DefaultPriority),
		Enabled:          boolOrDefault(r.Enable, true),
	}
	if err := d.Jobs.Create(job); err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(job.ID))
}

func (d OpenApiDeps) copyJob(c *gin.Context) {
	appID := appIDFrom(c, nil)
	jobID := formInt64(c, "jobId")
	if appID <= 0 || jobID <= 0 {
		c.JSON(http.StatusOK, ResultFail("appId / jobId 非法"))
		return
	}
	cp, err := d.Jobs.Copy(appID, jobID)
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(cp.ID))
}

func (d OpenApiDeps) exportJob(c *gin.Context) {
	job, err := d.jobBelongToApp(formInt64(c, "jobId"), appIDFrom(c, nil))
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	dto := jobToDTOWithExecutor(job, d.Executors)
	// 对齐 SaveJobInfoRequest 形状(枚举用 PowerJob 名称,便于回灌 saveJob)
	out := gin.H{
		"id":                 dto.ID,
		"jobName":            dto.JobName,
		"appId":              dto.AppID,
		"jobParams":          dto.JobParams,
		"timeExpressionType": dto.TimeExpressionType,
		"timeExpression":     dto.TimeExpression,
		"executeType":        "STANDALONE",
		"processorType":      "JAVA",
		"concurrency":        dto.Concurrency,
		"instanceTimeLimit":  dto.InstanceTimeLimit,
		"instanceRetryNum":   dto.InstanceRetryNum,
		"enable":             dto.Status == 1,
		"tag":                dto.Tag,
	}
	if dto.JobDescription != "" {
		out["jobDescription"] = dto.JobDescription
	}
	if dto.StartTime > 0 {
		out["startTime"] = dto.StartTime
	}
	if dto.EndTime > 0 {
		out["endTime"] = dto.EndTime
	}
	if dto.ExecutorType != "" {
		out["executorType"] = dto.ExecutorType
	}
	if dto.ExecutorConfig != "" {
		out["executorConfig"] = dto.ExecutorConfig
	}
	if dto.MaxWaitSeconds > 0 {
		out["maxWaitSeconds"] = dto.MaxWaitSeconds
	}
	if dto.RetryIntervalSec > 0 {
		out["retryIntervalSec"] = dto.RetryIntervalSec
	}
	if dto.RetryJitter != "" {
		out["retryJitter"] = dto.RetryJitter
	}
	if dto.RetryMaxBackoffSec > 0 {
		out["retryMaxBackoffSec"] = dto.RetryMaxBackoffSec
	}
	if dto.DefaultPriority != 0 {
		out["defaultPriority"] = dto.DefaultPriority
	}
	if dto.CallbackURL != "" {
		out["callbackUrl"] = dto.CallbackURL
	}
	if len(dto.CallbackHeaders) > 0 {
		out["callbackHeaders"] = dto.CallbackHeaders
	}
	c.JSON(http.StatusOK, ResultOK(out))
}

func (d OpenApiDeps) deleteJob(c *gin.Context) {
	appID := appIDFrom(c, nil)
	jobID := formInt64(c, "jobId")
	if _, err := d.jobBelongToApp(jobID, appID); err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	if err := d.Jobs.Delete(appID, jobID); err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(nil))
}

func (d OpenApiDeps) setJobEnabled(c *gin.Context, enabled bool) {
	appID := appIDFrom(c, nil)
	jobID := formInt64(c, "jobId")
	if _, err := d.jobBelongToApp(jobID, appID); err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	if err := d.Jobs.Update(appID, jobID, map[string]any{"enabled": enabled}); err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(nil))
}

func (d OpenApiDeps) disableJob(c *gin.Context) { d.setJobEnabled(c, false) }
func (d OpenApiDeps) enableJob(c *gin.Context)  { d.setJobEnabled(c, true) }

// priorityFromInstanceParams 从 instanceParams(JSON 字符串)解析 priority 字段,作为本次触发的优先级。
//
// 业务背景:原版 PowerJob 的 runJob / runJob2 协议(RunJobRequest)不携带 priority,
// 无法在协议层直接新增字段——加在表单/JSON 顶层会破坏与 PowerJob 客户端的兼容。
// 为适配业务系统"触发指定任务时指定优先级"的能力,约定在 instanceParams 内以 JSON
// 携带 priority(如 `{"priority":5, ...}`)间接传递,服务端在此解出后注入实例。
//
// 容错:instanceParams 为空、非合法 JSON、无 priority 字段或类型不可识别时,一律回退 0
// ——与原触发行为完全一致,不影响存量调用与 PowerJob 兼容性。
// 兼容数字与字符串两种 JSON 写法(对齐项目 flexInt64 的宽松语义)。
func priorityFromInstanceParams(params string) int {
	if params == "" {
		return 0
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(params), &m); err != nil {
		return 0
	}
	switch v := m["priority"].(type) {
	case float64:
		return int(v)
	case string:
		n, err := strconv.Atoi(strings.TrimSpace(v))
		if err != nil {
			return 0
		}
		return n
	default:
		return 0
	}
}

// extractAndMergeCallbackHeaders 从 instanceParams JSON 提取并剥离 "callbackHeaders" 字段(防业务回调令牌泄露给 worker),
// 再与顶层传入的 callbackHeaders 合并(顶层优先级高于 instanceParams)。
// 非 JSON 或不含 "callbackHeaders" 的 instanceParams 原样透传不报错;但若含畸形 "callbackHeaders"(非对象/值非字符串)
// 或 header 校验失败则显式返回 error。
func extractAndMergeCallbackHeaders(instanceParams string, topLevel map[string]string) (cleanedParams string, merged map[string]string, err error) {
	cleanedParams = instanceParams
	var fromParam map[string]string
	trimmed := strings.TrimSpace(instanceParams)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var obj map[string]json.RawMessage
		if json.Unmarshal([]byte(trimmed), &obj) == nil {
			if rawHdrs, ok := obj["callbackHeaders"]; ok {
				rawTrim := strings.TrimSpace(string(rawHdrs))
				if rawTrim != "null" {
					parsed, pErr := domain.UnmarshalStrictHeaders(rawHdrs)
					if pErr != nil {
						return "", nil, fmt.Errorf("instanceParams.callbackHeaders 解析失败: %w", pErr)
					}
					fromParam = parsed
				}
				delete(obj, "callbackHeaders")
				b, mErr := json.Marshal(obj)
				if mErr != nil {
					return "", nil, mErr
				}
				cleanedParams = string(b)
			}
		}
	}
	var normParam, normTop map[string]string
	if len(fromParam) > 0 {
		normParam, err = domain.ValidateCallbackHeaders(fromParam, true)
		if err != nil {
			return "", nil, err
		}
	}
	if len(topLevel) > 0 {
		normTop, err = domain.ValidateCallbackHeaders(topLevel, true)
		if err != nil {
			return "", nil, err
		}
	}
	if len(normParam) == 0 && len(normTop) == 0 {
		return cleanedParams, nil, nil
	}
	merged = make(map[string]string, len(normParam)+len(normTop))
	for k, v := range normParam {
		merged[k] = v
	}
	for k, v := range normTop {
		merged[k] = v
	}
	return cleanedParams, merged, nil
}

// runJob POST /openApi/runJob(form:appId/jobId/instanceParams/delayMS|delay/callbackHeaders) → ResultDTO<Long>。
// 兼容客户端 delayMS 与 PowerJob 官方 delay(均毫秒)。instanceParams 可为 JSON 携带 priority
// (见 priorityFromInstanceParams),callbackHeaders 支持独立 form 参数或从 instanceParams JSON 提取并剥离。
func (d OpenApiDeps) runJob(c *gin.Context) {
	if err := c.Request.ParseForm(); err != nil {
		c.JSON(http.StatusOK, ResultFail("参数解析失败: "+err.Error()))
		return
	}
	appID := appIDFrom(c, nil)
	jobID := formInt64(c, "jobId")
	if appID <= 0 || jobID <= 0 {
		c.JSON(http.StatusOK, ResultFail("appId / jobId 非法"))
		return
	}
	delayMS := formInt64(c, "delayMS")
	if delayMS == 0 {
		delayMS = formInt64(c, "delay")
	}
	var topHeaders map[string]string
	if rawHdrs := strings.TrimSpace(formString(c, "callbackHeaders")); rawHdrs != "" {
		parsed, err := domain.UnmarshalStrictHeaders([]byte(rawHdrs))
		if err != nil {
			c.JSON(http.StatusOK, ResultFail("callbackHeaders 解析失败: "+err.Error()))
			return
		}
		topHeaders = parsed
	}
	instanceParams := formString(c, "instanceParams")
	priority := priorityFromInstanceParams(instanceParams)
	cleanedParams, mergedHeaders, err := extractAndMergeCallbackHeaders(instanceParams, topHeaders)
	if err != nil {
		c.JSON(http.StatusOK, ResultFail("callbackHeaders 非法: "+err.Error()))
		return
	}
	instanceID, err := d.Jobs.TriggerReturnInstanceWithHeaders(appID, jobID, priority, cleanedParams, delayMS, mergedHeaders, "openapi-runJob")
	if err != nil {
		c.JSON(http.StatusOK, ResultFail("触发失败: "+err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(instanceID))
}

// runJob2 POST /openApi/runJob2(JSON RunJobRequest) → PowerResultDTO<Long>。
// instanceParams 可为 JSON 携带 priority(见 priorityFromInstanceParams);callbackHeaders 支持顶层字段及从 instanceParams 提取剥离。
func (d OpenApiDeps) runJob2(c *gin.Context) {
	var r RunJobReq
	if err := c.ShouldBindJSON(&r); err != nil {
		c.JSON(http.StatusOK, PowerResultFail("参数解析失败: "+err.Error()))
		return
	}
	appID := appIDFrom(c, r.AppID)
	jobID := int64(0)
	if r.JobID != nil {
		jobID = *r.JobID
	}
	if appID <= 0 || jobID <= 0 {
		c.JSON(http.StatusOK, PowerResultFail("appId / jobId 非法"))
		return
	}
	delayMS := int64(0)
	if r.Delay != nil {
		delayMS = *r.Delay
	}
	priority := priorityFromInstanceParams(r.InstanceParams)
	cleanedParams, mergedHeaders, err := extractAndMergeCallbackHeaders(r.InstanceParams, r.CallbackHeaders)
	if err != nil {
		c.JSON(http.StatusOK, PowerResultFail("callbackHeaders 非法: "+err.Error()))
		return
	}
	instanceID, err := d.Jobs.TriggerReturnInstanceWithHeaders(appID, jobID, priority, cleanedParams, delayMS, mergedHeaders, "openapi-runJob2")
	if err != nil {
		c.JSON(http.StatusOK, PowerResultFail("触发失败: "+err.Error()))
		return
	}
	c.JSON(http.StatusOK, PowerResultOK(instanceID))
}

// ===== Instance =====

// resolveInstance 支持 instanceId 与 rootInstanceId 二选一查询(传 rootInstanceId 时返回重试链最新实例),
// 并按可选 appId 做归属校验。
func (d OpenApiDeps) resolveInstance(c *gin.Context) (*domain.Instance, error) {
	instanceID := formInt64(c, "instanceId")
	rootID := formInt64(c, "rootInstanceId")
	if instanceID > 0 && rootID > 0 {
		return nil, errors.New("instanceId 与 rootInstanceId 请二选一")
	}
	if instanceID <= 0 && rootID <= 0 {
		return nil, errors.New("instanceId 或 rootInstanceId 必填")
	}
	var (
		ins *domain.Instance
		err error
	)
	if rootID > 0 {
		ins, err = d.Instances.GetLatestByRoot(rootID)
	} else {
		ins, err = d.Instances.Get(instanceID)
	}
	if err != nil {
		return nil, errors.New("实例不存在")
	}
	if appID := appIDFrom(c, nil); appID > 0 && ins.AppID != appID {
		return nil, errors.New("实例不属于该 app")
	}
	return ins, nil
}

func (d OpenApiDeps) fetchInstanceStatus(c *gin.Context) {
	ins, err := d.resolveInstance(c)
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(DomainToWire(ins.Status)))
}

func (d OpenApiDeps) fetchInstanceInfo(c *gin.Context) {
	ins, err := d.resolveInstance(c)
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	jobParams := ""
	if job, err := d.Jobs.Get(ins.AppID, ins.JobID); err == nil {
		jobParams = job.JobParams
	}
	c.JSON(http.StatusOK, ResultOK(instanceToDTO(ins, jobParams)))
}

func (d OpenApiDeps) stopInstance(c *gin.Context) {
	ins, err := d.instanceBelongToApp(c, formInt64(c, "instanceId"))
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	if err := d.Instances.Stop(ins.ID); err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(nil))
}

func (d OpenApiDeps) cancelInstance(c *gin.Context) {
	ins, err := d.instanceBelongToApp(c, formInt64(c, "instanceId"))
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	if err := d.Instances.Cancel(ins.ID); err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(nil))
}

func (d OpenApiDeps) retryInstance(c *gin.Context) {
	ins, err := d.instanceBelongToApp(c, formInt64(c, "instanceId"))
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	if err := d.Instances.Retry(ins.ID); err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(nil))
}

// setInstancePriority POST /openApi/setInstancePriority(form: instanceId, priority[, appId])
// → ResultDTO<null>。tp-job 扩展端点(原版 PowerJob OpenAPI 无):调整 queued 实例优先级。
// 对齐 instance 区 form 风格(stop/cancel/retry);priority 必填(空串 fail),允许负值与 0;
// 非 queued fail(ErrInstanceNotQueued——push 架构下实例一旦派发,调整已无意义)。
// appId 带则校验实例归属(对齐 stop/cancel/retry 的尽力而为越权防护)。
func (d OpenApiDeps) setInstancePriority(c *gin.Context) {
	instanceID := formInt64(c, "instanceId")
	if instanceID <= 0 {
		c.JSON(http.StatusOK, ResultFail("instanceId 非法"))
		return
	}
	// priority 不可用 formInt64:0 与负值都是合法优先级,只能按"原始字段是否提供"判必填。
	pStr := formString(c, "priority")
	if pStr == "" {
		c.JSON(http.StatusOK, ResultFail("priority 不能为空"))
		return
	}
	priority, err := strconv.Atoi(strings.TrimSpace(pStr))
	if err != nil {
		c.JSON(http.StatusOK, ResultFail("priority 非法: " + pStr))
		return
	}
	ins, err := d.instanceBelongToApp(c, instanceID)
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	if err := d.Instances.SetPriority(ins.ID, priority); err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	c.JSON(http.StatusOK, ResultOK(nil))
}

func (d OpenApiDeps) queryInstance(c *gin.Context) {
	var q InstancePageQuery
	if err := c.ShouldBindJSON(&q); err != nil && !errors.Is(err, io.EOF) {
		c.JSON(http.StatusOK, ResultFail("参数解析失败: "+err.Error()))
		return
	}
	if q.PageSize <= 0 {
		q.PageSize = 10
	}
	if q.PageSize > 500 {
		q.PageSize = 500
	}
	if q.Index < 0 {
		q.Index = 0
	}
	if q.Index > 100000 {
		q.Index = 100000
	}
	appID := appIDFrom(c, q.AppID)
	// 单实例精确查走 Get
	if q.InstanceIDEq != nil {
		ins, err := d.Instances.Get(*q.InstanceIDEq)
		if err != nil {
			c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, Data: []InstanceInfoDTO{}}))
			return
		}
		if appID > 0 && ins.AppID != appID {
			c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, Data: []InstanceInfoDTO{}}))
			return
		}
		jobParams := ""
		if job, err := d.Jobs.Get(ins.AppID, ins.JobID); err == nil {
			jobParams = job.JobParams
		}
		c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, TotalItems: 1, TotalPages: 1, Data: []InstanceInfoDTO{instanceToDTO(ins, jobParams)}}))
		return
	}
	// 按 rootInstanceId / jobId 查询: <=0 直接返回空集合(避免 f.RootID/f.JobID<=0 被 List 忽略而返回全表实例)
	if (q.RootInstanceIDEq != nil && *q.RootInstanceIDEq <= 0) || (q.JobIDEq != nil && *q.JobIDEq <= 0) {
		c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, Data: []InstanceInfoDTO{}}))
		return
	}
	// 按 rootInstanceId 只查最新一条(同时应用 appId / jobIdEq / statusIn 过滤)
	if q.RootInstanceIDEq != nil && q.LatestOnly {
		ins, err := d.Instances.GetLatestByRoot(*q.RootInstanceIDEq)
		if err != nil {
			c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, Data: []InstanceInfoDTO{}}))
			return
		}
		if appID > 0 && ins.AppID != appID {
			c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, Data: []InstanceInfoDTO{}}))
			return
		}
		if q.JobIDEq != nil && ins.JobID != *q.JobIDEq {
			c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, Data: []InstanceInfoDTO{}}))
			return
		}
		if len(q.StatusIn) > 0 {
			matched := false
			for _, ws := range q.StatusIn {
				if ds, ok := WireToDomain(ws); ok && ds == ins.Status {
					matched = true
					break
				}
			}
			if !matched {
				c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, Data: []InstanceInfoDTO{}}))
				return
			}
		}
		jobParams := ""
		if job, err := d.Jobs.Get(ins.AppID, ins.JobID); err == nil {
			jobParams = job.JobParams
		}
		c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, TotalItems: 1, TotalPages: 1, Data: []InstanceInfoDTO{instanceToDTO(ins, jobParams)}}))
		return
	}
	// 分页:PowerJob index 0-based → tp-job page 1-based
	f := repository.InstanceFilter{Page: q.Index + 1, Size: q.PageSize}
	if q.JobIDEq != nil {
		f.JobID = *q.JobIDEq
	}
	if q.RootInstanceIDEq != nil {
		f.RootID = *q.RootInstanceIDEq
	}
	if appID > 0 {
		f.AppID = appID
	}
	if len(q.StatusIn) > 0 {
		// PowerJob statusIn 是列表(status IN […]),逐个翻译;若传入的码全非法则直接返回空集合(避免退化为全表查)。
		statuses := make([]string, 0, len(q.StatusIn))
		for _, ws := range q.StatusIn {
			if ds, ok := WireToDomain(ws); ok {
				statuses = append(statuses, ds)
			}
		}
		if len(statuses) == 0 {
			c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, Data: []InstanceInfoDTO{}}))
			return
		}
		f.StatusIn = statuses
	}
	list, total, err := d.Store.Instance.List(f)
	if err != nil {
		c.JSON(http.StatusOK, ResultFail(err.Error()))
		return
	}
	// 批量预加载 jobParams(消除 N+1),仿 own listInstances 的 ListByIDs 模式
	jobSet := make(map[int64]struct{}, len(list))
	for i := range list {
		jobSet[list[i].JobID] = struct{}{}
	}
	jobIDs := make([]int64, 0, len(jobSet))
	for id := range jobSet {
		jobIDs = append(jobIDs, id)
	}
	params := make(map[int64]string, len(jobIDs))
	if len(jobIDs) > 0 {
		if jobs, err := d.Store.Job.ListByIDs(jobIDs); err == nil {
			for i := range jobs {
				params[jobs[i].ID] = jobs[i].JobParams
			}
		}
	}
	out := make([]InstanceInfoDTO, 0, len(list))
	for i := range list {
		out = append(out, instanceToDTO(&list[i], params[list[i].JobID]))
	}
	totalPages := 0
	if total > 0 {
		totalPages = int((total + int64(q.PageSize) - 1) / int64(q.PageSize))
	}
	c.JSON(http.StatusOK, ResultOK(PageResult{Index: q.Index, PageSize: q.PageSize, TotalPages: totalPages, TotalItems: total, Data: out}))
}

// ===== 指针字段取值兜底 =====

func strOrDefault(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
func intVal(p *int) int {
	if p == nil {
		return 0
	}
	return *p
}
func int64Val(p *int64) int64 {
	if p == nil {
		return 0
	}
	return *p
}
func intOrDefault(p *int, def int) int {
	if p == nil || *p <= 0 {
		return def
	}
	return *p
}
func boolOrDefault(p *bool, def bool) bool {
	if p == nil {
		return def
	}
	return *p
}
