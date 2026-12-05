import { CheckCircleOutlined, ClockCircleOutlined, CloudSyncOutlined, DeleteOutlined, EditOutlined, PauseCircleOutlined, PlayCircleOutlined, PlusOutlined, ReloadOutlined, ThunderboltOutlined } from '@ant-design/icons';
import { App as AntApp, Button, Form, Popconfirm, Space, Table, Tag, Tooltip, Typography } from 'antd';
import type { ColumnsType } from 'antd/es/table';
import dayjs from 'dayjs';
import { useEffect, useRef, useState } from 'react';
import { api } from '../api';
import { PAGE_SIZE, compactObject, formatTime } from '../lib';
import { formatScheduleExpr, isAutoKind, scheduleExprFromForm, scheduleKindOptions } from '../schedule';
import type { ExecutorMeta, JobCreateValues, JobUpdateValues, JobView } from '../types';
import AppGate from './AppGate';
import ImportPowerJobModal from './ImportPowerJobModal';
import JobDetailDrawer from './JobDetailDrawer';
import JobModal from './JobModal';
import SectionCard from './SectionCard';
import StatCard from './StatCard';

const { Text, Title } = Typography;

export default function JobsView(props: { appId?: number; isAdmin?: boolean; onError: (error: unknown) => void }) {
    const { message } = AntApp.useApp();
    const [form] = Form.useForm();
    const [jobs, setJobs] = useState<JobView[]>([]);
    const [allJobs, setAllJobs] = useState<JobView[]>([]);
    const [total, setTotal] = useState(0);
    const [page, setPage] = useState(1);
    const [size, setSize] = useState(PAGE_SIZE);
    const [loading, setLoading] = useState(false);
    const [submitting, setSubmitting] = useState(false);
    const [modalOpen, setModalOpen] = useState(false);
    const [editingJob, setEditingJob] = useState<JobView>();
    const [detailJob, setDetailJob] = useState<JobView>();
    const [importOpen, setImportOpen] = useState(false);
    const [executors, setExecutors] = useState<ExecutorMeta[]>([]);
    const loadSeqRef = useRef(0);
    const allSeqRef = useRef(0);

    useEffect(() => {
        let cancelled = false;
        api.executors
            .list()
            .then((list) => {
                if (!cancelled && Array.isArray(list)) setExecutors(list);
            })
            .catch(() => {
                // 获取执行器元数据失败时静默降级为默认 http
            });
        return () => {
            cancelled = true;
        };
    }, []);

    const load = async (p = page, s = size, targetAppId = props.appId) => {
        if (!targetAppId) return;
        const seq = ++loadSeqRef.current;
        setLoading(true);
        try {
            const data = await api.jobs.list(targetAppId, { page: p, size: s });
            if (seq !== loadSeqRef.current) return;
            setJobs(data.list || []);
            setTotal(data.total);
        } catch (error) {
            if (seq === loadSeqRef.current) props.onError(error);
        } finally {
            if (seq === loadSeqRef.current) setLoading(false);
        }
    };

    // 取一批任务用于 KPI 聚合(启用/停用/自动调度数),独立于分页列表
    const loadAll = async (targetAppId = props.appId) => {
        if (!targetAppId) return;
        const seq = ++allSeqRef.current;
        try {
            const data = await api.jobs.list(targetAppId, { page: 1, size: 200 });
            if (seq !== allSeqRef.current) return;
            setAllJobs(data.list || []);
        } catch {
            // KPI 非关键,失败静默
        }
    };

    const refresh = () => {
        void load();
        void loadAll();
    };

    useEffect(() => {
        loadSeqRef.current += 1;
        allSeqRef.current += 1;
        setPage(1);
        setJobs([]);
        setAllJobs([]);
        setTotal(0);
        setDetailJob(undefined);
        setModalOpen(false);
        setImportOpen(false);
        if (props.appId) {
            void load(1, size, props.appId);
            void loadAll(props.appId);
        }
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [props.appId]);

    const openCreate = () => {
        setEditingJob(undefined);
        form.resetFields();
        const httpMeta = executors.find((e) => e.type === 'http');
        form.setFieldsValue({
            execute_type: 'http',
            executor_config: httpMeta?.config_required ? (httpMeta.config_template || '') : '',
            schedule_kind: 'api',
            timeout_sec: 30,
            retry_count: 0,
            retry_interval_sec: 0,
            max_concurrency: 1,
            max_wait_seconds: 0,
            default_priority: 0,
            callback_header_list: [],
            enabled: true,
        });
        setModalOpen(true);
    };

    const openEdit = (job: JobView) => {
        setEditingJob(job);
        form.resetFields();
        const headerList = Object.entries(job.callback_headers || {}).map(([key, value]) => ({ key, value }));
        form.setFieldsValue({
            ...job,
            execute_type: job.execute_type || 'http',
            executor_config: job.executor_config || '',
            callback_header_list: headerList,
            run_at: job.schedule_kind === 'run_at' && job.schedule_expr ? dayjs(job.schedule_expr) : undefined,
            start_time: job.start_time ? dayjs(job.start_time) : undefined,
            end_time: job.end_time ? dayjs(job.end_time) : undefined,
        });
        setModalOpen(true);
    };

    const submit = async () => {
        if (!props.appId) return;
        let raw: Record<string, unknown>;
        try {
            raw = await form.validateFields();
        } catch {
            return;
        }
        // schedule_expr 按 kind 整理:run_at→ISO;fix_rate/fix_delay/delay→String(number);cron→原值;api→忽略
        const kind = raw.schedule_kind as JobCreateValues['schedule_kind'];
        const expr = scheduleExprFromForm(kind, raw.schedule_expr, raw.run_at);
        // 生效窗口仅对自动调度类型(cron/fix_rate/fix_delay/delay)有意义;其余类型强制 0(清空),
        // 避免从 cron 切到 api/run_at 时残留的窗口值被误存。
        const isAuto = isAutoKind(kind);
        const rawHeaders = (raw.callback_header_list as Array<{ key?: string; value?: string }> | undefined) || [];
        const callbackHeaders: Record<string, string> = {};
        for (const item of rawHeaders) {
            const k = (item?.key || '').trim();
            if (k) callbackHeaders[k] = item?.value ?? '';
        }
        const executeType = typeof raw.execute_type === 'string' && raw.execute_type ? raw.execute_type : 'http';
        const execMeta = executors.find((e) => e.type === executeType);
        const rawExecConfig = typeof raw.executor_config === 'string' ? raw.executor_config : '';
        const values: Record<string, unknown> = compactObject({
            name: typeof raw.name === 'string' ? raw.name.trim() : raw.name,
            description: raw.description,
            schedule_kind: kind,
            schedule_expr: expr,
            job_params: raw.job_params,
            tag: executeType === 'http' ? raw.tag : undefined,
            timeout_sec: raw.timeout_sec,
            max_concurrency: raw.max_concurrency,
            max_wait_seconds: raw.max_wait_seconds,
            retry_count: raw.retry_count,
            retry_interval_sec: raw.retry_interval_sec,
            retry_jitter: raw.retry_jitter,
            retry_max_backoff_sec: raw.retry_max_backoff_sec,
            default_priority: raw.default_priority,
            start_time: isAuto && raw.start_time ? (raw.start_time as dayjs.Dayjs).valueOf() : 0,
            end_time: isAuto && raw.end_time ? (raw.end_time as dayjs.Dayjs).valueOf() : 0,
            callback_url: raw.callback_url,
            enabled: raw.enabled,
        });
        if (editingJob) {
            // 编辑态允许清空可选字符串/调度表达式,以及把数值字段重置回 0
            values.description = raw.description ?? '';
            values.job_params = raw.job_params ?? '';
            values.tag = executeType === 'http' ? (raw.tag ?? '') : '';
            values.schedule_expr = kind === 'api' ? '' : (expr ?? '');
            values.callback_url = raw.callback_url ?? '';
            values.retry_jitter = raw.retry_jitter ?? '';
            values.callback_headers = callbackHeaders;
            values.timeout_sec = raw.timeout_sec ?? 0;
            values.max_wait_seconds = raw.max_wait_seconds ?? 0;
            values.retry_count = raw.retry_count ?? 0;
            values.retry_interval_sec = raw.retry_interval_sec ?? 0;
            values.retry_max_backoff_sec = raw.retry_max_backoff_sec ?? 0;
            values.default_priority = raw.default_priority ?? 0;
            // 仅当执行器类型或配置发生变化时才携带对应字段，避免仅修改普通字段时误触配置覆盖
            const oldType = editingJob.execute_type || 'http';
            const oldConfig = editingJob.executor_config || '';
            const typeChanged = executeType !== oldType;
            const configChanged = rawExecConfig !== oldConfig;
            if (typeChanged) {
                values.execute_type = executeType;
                values.executor_config = execMeta?.config_required || rawExecConfig.trim() !== '' ? rawExecConfig : '';
            } else if (configChanged) {
                values.executor_config = rawExecConfig;
            }
        } else {
            values.execute_type = executeType;
            values.executor_config = execMeta?.config_required || rawExecConfig.trim() !== '' ? rawExecConfig : '';
            if (Object.keys(callbackHeaders).length > 0) {
                values.callback_headers = callbackHeaders;
            }
        }
        setSubmitting(true);
        try {
            if (editingJob) {
                await api.jobs.update(props.appId, editingJob.id, values as JobUpdateValues);
                message.success('任务已更新');
            } else {
                await api.jobs.create(props.appId, values as unknown as JobCreateValues);
                message.success('任务已创建');
            }
            setModalOpen(false);
            refresh();
        } catch (error) {
            props.onError(error);
        } finally {
            setSubmitting(false);
        }
    };

    const remove = async (id: number) => {
        if (!props.appId) return;
        try {
            await api.jobs.remove(props.appId, id);
            message.success('任务已删除');
            refresh();
        } catch (error) {
            props.onError(error);
        }
    };

    const trigger = async (id: number) => {
        if (!props.appId) return;
        try {
            await api.jobs.trigger(props.appId, id, {});
            message.success('已触发任务');
        } catch (error) {
            props.onError(error);
        }
    };

    // KPI 聚合
    const enabledCount = allJobs.filter((j) => j.enabled).length;
    const autoCount = allJobs.filter((j) => j.schedule_kind && isAutoKind(j.schedule_kind)).length;

    const renderExecutorTag = (executeType?: string) => {
        const type = executeType || 'http';
        const meta = executors.find((e) => e.type === type);
        const tag =
            type === 'aliyun_fc' ? (
                <Tag color="blue" style={{ fontWeight: 500 }}>阿里云 FC</Tag>
            ) : type === 'http' ? (
                <Tag style={{ fontWeight: 500 }}>HTTP</Tag>
            ) : (
                <Tag color="purple" style={{ fontWeight: 500 }}>{meta?.display_name || type}</Tag>
            );
        return meta?.display_name ? <Tooltip title={meta.display_name}>{tag}</Tooltip> : tag;
    };

    const columns: ColumnsType<JobView> = [
        {
            title: '任务',
            dataIndex: 'name',
            render: (_, record) => (
                <Space orientation="vertical" size={0}>
                    <Button type="link" className="link-button" onClick={() => setDetailJob(record)}>
                        {record.name}
                    </Button>
                    <Text type="secondary" style={{ fontSize: 12 }}>ID {record.id}</Text>
                </Space>
            ),
        },
        {
            title: '执行器',
            dataIndex: 'execute_type',
            width: 130,
            render: (value?: string) => renderExecutorTag(value),
        },
        {
            title: '调度',
            render: (_, record) => {
                const kindLabel = scheduleKindOptions.find((opt) => opt.value === record.schedule_kind)?.label || record.schedule_kind;
                return (
                    <Space orientation="vertical" size={0}>
                        <Tag style={{ fontWeight: 500 }}>{kindLabel}</Tag>
                        <Text type="secondary" style={{ fontSize: 12 }}>{formatScheduleExpr(record)}</Text>
                    </Space>
                );
            },
        },
        { title: '下次执行', dataIndex: 'next_run_time', render: formatTime, width: 180 },
        {
            title: '状态',
            dataIndex: 'enabled',
            width: 90,
            render: (value: boolean) => (
                <span style={{ display: 'inline-flex', alignItems: 'center', gap: 6 }}>
                    <i style={{ width: 8, height: 8, borderRadius: '50%', background: value ? '#52c41a' : '#bfbfbf', display: 'inline-block' }} />
                    {value ? '启用' : '停用'}
                </span>
            ),
        },
        {
            title: '操作',
            width: 140,
            fixed: 'right',
            render: (_, record) => (
                <Space size="small">
                    <Tooltip title="触发">
                        <Button size="small" icon={<PlayCircleOutlined />} onClick={() => trigger(record.id)} />
                    </Tooltip>
                    <Tooltip title="编辑">
                        <Button size="small" icon={<EditOutlined />} onClick={() => openEdit(record)} />
                    </Tooltip>
                    <Popconfirm title="删除任务" onConfirm={() => remove(record.id)}>
                        <Tooltip title="删除">
                            <Button size="small" danger icon={<DeleteOutlined />} />
                        </Tooltip>
                    </Popconfirm>
                </Space>
            ),
        },
    ];

    return (
        <section className="view">
            <AppGate appId={props.appId} />
            <div className="view-head">
                <div>
                    <Title level={3}>任务管理</Title>
                    <Text type="secondary">维护 Job(cron / fix_rate / fix_delay / delay / run_at / api),支持手动触发。</Text>
                </div>
                <Button type="primary" icon={<PlusOutlined />} onClick={openCreate} disabled={!props.appId}>
                    新建任务
                </Button>
            </div>
            <div className="stat-row">
                <StatCard label="任务总数" value={total} hint="当前应用" icon={<ClockCircleOutlined />} tint="#1677ff" loading={loading} />
                <StatCard label="启用" value={enabledCount} hint={`占比 ${allJobs.length ? Math.round((enabledCount / allJobs.length) * 100) : 0}%`} icon={<CheckCircleOutlined />} tint="#52c41a" loading={loading} />
                <StatCard label="停用" value={allJobs.length - enabledCount} icon={<PauseCircleOutlined />} tint="#faad14" loading={loading} />
                <StatCard label="自动调度" value={autoCount} hint="cron/fix_rate/fix_delay/delay" icon={<ThunderboltOutlined />} tint="#722ed1" loading={loading} />
            </div>
            <SectionCard
                title="任务列表"
                sub={`共 ${total} 条`}
                extra={
                    <Space>
                        {props.isAdmin && (
                            <Button icon={<CloudSyncOutlined />} onClick={() => setImportOpen(true)} disabled={!props.appId}>
                                从 PowerJob 导入
                            </Button>
                        )}
                        <Button icon={<ReloadOutlined />} onClick={refresh} loading={loading}>
                            刷新
                        </Button>
                    </Space>
                }
            >
                <Table
                    rowKey="id"
                    columns={columns}
                    className="table-container"
                    dataSource={jobs}
                    loading={loading}
                    scroll={{ x: 1200 }}
                    pagination={{
                        current: page,
                        pageSize: size,
                        total,
                        showSizeChanger: true,
                        onChange: (p, s) => {
                            setPage(p);
                            setSize(s);
                            load(p, s);
                        },
                    }}
                />
            </SectionCard>
            <JobModal
                open={modalOpen}
                confirmLoading={submitting}
                editingJob={editingJob}
                executors={executors}
                form={form}
                onCancel={() => setModalOpen(false)}
                onOk={submit}
            />
            <JobDetailDrawer job={detailJob} executors={executors} onClose={() => setDetailJob(undefined)} />
            <ImportPowerJobModal
                open={importOpen}
                appId={props.appId}
                onClose={() => setImportOpen(false)}
                onImported={() => {
                    message.success('任务列表已刷新');
                    refresh();
                }}
                onError={props.onError}
            />
        </section>
    );
}
