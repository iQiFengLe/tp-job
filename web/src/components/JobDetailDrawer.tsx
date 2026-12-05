import { Descriptions, Drawer, Space, Tag, Typography } from 'antd';
import { formatTime } from '../lib';
import { formatScheduleExpr, scheduleKindOptions } from '../schedule';
import type { ExecutorMeta, JobView } from '../types';

const { Text } = Typography;

export default function JobDetailDrawer(props: { job?: JobView; executors?: ExecutorMeta[]; onClose: () => void }) {
  const job = props.job;
  const kindLabel = job ? scheduleKindOptions.find((opt) => opt.value === job.schedule_kind)?.label || job.schedule_kind : '';
  const execType = job?.execute_type || 'http';
  const execMeta = props.executors?.find((e) => e.type === execType);

  return (
    <Drawer open={Boolean(job)} onClose={props.onClose} size={600} title="任务详情">
      {job && (
        <Descriptions column={1} bordered size="medium">
          <Descriptions.Item label="ID">{job.id}</Descriptions.Item>
          <Descriptions.Item label="名称">{job.name}</Descriptions.Item>
          <Descriptions.Item label="任务描述">
            {job.description ? <Text style={{ whiteSpace: 'pre-wrap' }}>{job.description}</Text> : '-'}
          </Descriptions.Item>
          <Descriptions.Item label="执行器类型">
            <Space size={8} wrap>
              {execType === 'aliyun_fc' ? (
                <Tag color="blue" style={{ fontWeight: 500 }}>阿里云 FC</Tag>
              ) : execType === 'http' ? (
                <Tag style={{ fontWeight: 500 }}>HTTP</Tag>
              ) : (
                <Tag color="purple" style={{ fontWeight: 500 }}>{execType}</Tag>
              )}
              {execMeta?.display_name && <Text type="secondary">{execMeta.display_name}</Text>}
            </Space>
          </Descriptions.Item>
          <Descriptions.Item label="执行器配置 (JSON5)">
            {job.executor_config ? (
              <pre
                style={{
                  margin: 0,
                  padding: '10px 12px',
                  borderRadius: 6,
                  background: 'rgba(128, 128, 128, 0.08)',
                  fontFamily: "'SF Mono', 'Consolas', 'Monaco', 'Courier New', monospace",
                  fontSize: 12,
                  lineHeight: 1.6,
                  whiteSpace: 'pre-wrap',
                  wordBreak: 'break-all',
                  maxHeight: 320,
                  overflow: 'auto',
                }}
              >
                {job.executor_config}
              </pre>
            ) : (
              '-'
            )}
          </Descriptions.Item>
          <Descriptions.Item label="调度类型">
            <Tag style={{ fontWeight: 500 }}>{kindLabel}</Tag>
          </Descriptions.Item>
          <Descriptions.Item label="调度表达式">{formatScheduleExpr(job)}</Descriptions.Item>
          <Descriptions.Item label="标签">{job.tag || '-'}</Descriptions.Item>
          <Descriptions.Item label="回调 URL">{job.callback_url || '-'}</Descriptions.Item>
          <Descriptions.Item label="回调 Headers">
            {job.callback_headers && Object.keys(job.callback_headers).length > 0 ? (
              <div style={{ display: 'flex', flexDirection: 'column', gap: 4 }}>
                {Object.entries(job.callback_headers).map(([k, v]) => (
                  <Text key={k} code style={{ whiteSpace: 'pre-wrap' }}>
                    {k}: {v}
                  </Text>
                ))}
              </div>
            ) : (
              '-'
            )}
          </Descriptions.Item>
          <Descriptions.Item label="任务参数">
            <Text code style={{ whiteSpace: 'pre-wrap' }}>{job.job_params || '-'}</Text>
          </Descriptions.Item>
          <Descriptions.Item label="超时秒数">{job.timeout_sec || '-'}</Descriptions.Item>
          <Descriptions.Item label="最大并发">{job.max_concurrency || '-'}</Descriptions.Item>
          <Descriptions.Item label="排队等待秒">{job.max_wait_seconds || '-'}</Descriptions.Item>
          <Descriptions.Item label="重试次数">{job.retry_count || 0}</Descriptions.Item>
          <Descriptions.Item label="重试间隔秒">{job.retry_interval_sec || 0}</Descriptions.Item>
          <Descriptions.Item label="抖动因子">{job.retry_jitter || '-'}</Descriptions.Item>
          <Descriptions.Item label="退避上限秒">{job.retry_max_backoff_sec || '默认 1800'}</Descriptions.Item>
          <Descriptions.Item label="默认优先级">{job.default_priority || 0}</Descriptions.Item>
          <Descriptions.Item label="状态">
            <Tag color={job.enabled ? 'success' : 'default'} style={{ fontWeight: 500 }}>
              {job.enabled ? '启用' : '停用'}
            </Tag>
          </Descriptions.Item>
          <Descriptions.Item label="生效窗口">
            {(job.start_time || job.end_time)
              ? `${job.start_time ? formatTime(job.start_time) : '无起始'} ~ ${job.end_time ? formatTime(job.end_time) : '无截止'}`
              : '-'}
          </Descriptions.Item>
          <Descriptions.Item label="下次执行">{formatTime(job.next_run_time)}</Descriptions.Item>
          <Descriptions.Item label="创建时间">{formatTime(job.created_at)}</Descriptions.Item>
          <Descriptions.Item label="更新时间">{formatTime(job.updated_at)}</Descriptions.Item>
        </Descriptions>
      )}
    </Drawer>
  );
}
