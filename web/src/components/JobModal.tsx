import { MinusCircleOutlined, PlusOutlined, UndoOutlined } from '@ant-design/icons';
import { Button, DatePicker, Form, Input, InputNumber, Modal, Popconfirm, Select, Space, Switch, Typography } from 'antd';
import JSON5 from 'json5';
import { useEffect, useRef, useState } from 'react';
import { scheduleKindOptions } from '../schedule';
import type { ExecutorMeta, JobView, ScheduleKind } from '../types';

const { Text } = Typography;

const DEFAULT_EXECUTORS: ExecutorMeta[] = [
  {
    type: 'http',
    display_name: '自建 Worker (HTTP / PowerJob)',
    description: '由在线心跳注册的 Worker 节点执行，按 Tag 路由',
    config_required: false,
    config_template: '{\n  // 自建 Worker 通过心跳自动注册，无需在此填写额外连接配置\n}',
  },
];

export default function JobModal(props: {
  open: boolean;
  confirmLoading?: boolean;
  editingJob?: JobView;
  executors: ExecutorMeta[];
  form: ReturnType<typeof Form.useForm>[0];
  onCancel: () => void;
  onOk: () => void;
}) {
  const kind = Form.useWatch('schedule_kind', props.form) as ScheduleKind | undefined;
  const executeType = (Form.useWatch('execute_type', props.form) as string | undefined) || 'http';
  const executorConfig = Form.useWatch('executor_config', props.form) as string | undefined;

  const executorList = props.executors.length > 0 ? props.executors : DEFAULT_EXECUTORS;
  const currentMeta = executorList.find((e) => e.type === executeType);
  const selectOptions = executorList.some((e) => e.type === executeType)
    ? executorList.map((e) => ({ value: e.type, label: e.display_name }))
    : [...executorList.map((e) => ({ value: e.type, label: e.display_name })), { value: executeType, label: executeType }];

  const draftsRef = useRef<Record<string, string>>({});
  const prevTypeRef = useRef<string>('http');
  const [expandOptionalConfig, setExpandOptionalConfig] = useState(false);

  useEffect(() => {
    if (!props.open) return;
    const initType = props.editingJob?.execute_type || 'http';
    const initConfig = props.editingJob?.executor_config || '';
    draftsRef.current = props.editingJob ? { [initType]: initConfig } : {};
    prevTypeRef.current = initType;
    setExpandOptionalConfig(Boolean(initConfig.trim()));
  }, [props.open, props.editingJob]);

  const handleExecutorChange = (nextType: string) => {
    const prevType = prevTypeRef.current || 'http';
    const curVal = props.form.getFieldValue('executor_config');
    draftsRef.current[prevType] = typeof curVal === 'string' ? curVal : '';

    const targetMeta = executorList.find((e) => e.type === nextType);
    let nextConfig: string;
    if (Object.prototype.hasOwnProperty.call(draftsRef.current, nextType)) {
      nextConfig = draftsRef.current[nextType];
    } else if (targetMeta?.config_required) {
      nextConfig = targetMeta.config_template || '';
    } else {
      nextConfig = '';
    }

    prevTypeRef.current = nextType;
    setExpandOptionalConfig(Boolean(nextConfig.trim()));
    props.form.setFields([{ name: 'executor_config', value: nextConfig, errors: [] }]);
  };

  const handleResetTemplate = () => {
    const tpl = currentMeta?.config_template || '{}';
    draftsRef.current[executeType] = tpl;
    props.form.setFields([{ name: 'executor_config', value: tpl, errors: [] }]);
  };

  const handleExpandOptional = () => {
    setExpandOptionalConfig(true);
    const curVal = props.form.getFieldValue('executor_config');
    if ((!curVal || !String(curVal).trim()) && currentMeta?.config_template) {
      props.form.setFields([{ name: 'executor_config', value: currentMeta.config_template, errors: [] }]);
    }
  };

  const handleCollapseOptional = () => {
    setExpandOptionalConfig(false);
    const curVal = props.form.getFieldValue('executor_config');
    const tpl = (currentMeta?.config_template || '').trim();
    if (typeof curVal === 'string' && (!curVal.trim() || curVal.trim() === tpl)) {
      props.form.setFields([{ name: 'executor_config', value: '', errors: [] }]);
    }
  };

  const showConfigEditor = Boolean(currentMeta?.config_required || expandOptionalConfig);
  const isModifiedFromTemplate = Boolean(
    executorConfig &&
      executorConfig.trim() !== '' &&
      executorConfig.trim() !== (currentMeta?.config_template || '').trim(),
  );

  return (
    <Modal
      title={props.editingJob ? '编辑任务' : '新建任务'}
      open={props.open}
      confirmLoading={props.confirmLoading}
      onCancel={props.onCancel}
      onOk={props.onOk}
      width={900}
      destroyOnHidden
    >
      <Form form={props.form} layout="vertical">
        <div className="form-grid">
          <Form.Item name="name" label="任务名称" rules={[{ required: true, whitespace: true, message: '请输入任务名称' }]}>
            <Input />
          </Form.Item>
          <Form.Item
            name="execute_type"
            label="执行器类型"
            rules={[{ required: true, message: '请选择执行器类型' }]}
            extra={currentMeta?.description}
          >
            <Select options={selectOptions} onChange={handleExecutorChange} />
          </Form.Item>
          <Form.Item name="schedule_kind" label="调度类型" rules={[{ required: true }]}>
            <Select
              options={scheduleKindOptions}
              onChange={() => props.form.setFieldsValue({ schedule_expr: undefined, run_at: undefined })}
            />
          </Form.Item>
          {kind === 'cron' && (
            <Form.Item name="schedule_expr" label="Cron 表达式" rules={[{ required: true }]}>
              <Input placeholder="0 9 * * *" />
            </Form.Item>
          )}
          {kind === 'fix_rate' && (
            <Form.Item name="schedule_expr" label="固定频率(毫秒)" rules={[{ required: true }]}>
              <InputNumber min={1} className="full" />
            </Form.Item>
          )}
          {kind === 'fix_delay' && (
            <Form.Item name="schedule_expr" label="固定延迟(毫秒)" rules={[{ required: true }]}>
              <InputNumber min={1} className="full" />
            </Form.Item>
          )}
          {kind === 'delay' && (
            <Form.Item name="schedule_expr" label="延迟秒数" rules={[{ required: true }]}>
              <InputNumber min={1} className="full" />
            </Form.Item>
          )}
          {kind === 'run_at' && (
            <Form.Item name="run_at" label="计划执行时间" rules={[{ required: true }]}>
              <DatePicker showTime className="full" />
            </Form.Item>
          )}
          {(kind === 'cron' || kind === 'fix_rate' || kind === 'fix_delay' || kind === 'delay') && (
            <>
              <Form.Item name="start_time" label="生效开始时间">
                <DatePicker showTime className="full" />
              </Form.Item>
              <Form.Item name="end_time" label="生效结束时间">
                <DatePicker showTime className="full" />
              </Form.Item>
            </>
          )}
        </div>
        {showConfigEditor ? (
          <div style={{ marginBottom: 24 }}>
            <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', marginBottom: 8 }}>
              <span>
                {currentMeta?.config_required && <span style={{ color: '#ff4d4f', marginRight: 4 }}>*</span>}
                执行器配置 (JSON5)
              </span>
              <Space size={12}>
                {!currentMeta?.config_required && (
                  <Button type="link" size="small" style={{ padding: 0 }} onClick={handleCollapseOptional}>
                    收起
                  </Button>
                )}
                {isModifiedFromTemplate ? (
                  <Popconfirm title="将使用默认模板覆盖当前编辑内容，确认重置？" onConfirm={handleResetTemplate}>
                    <Button type="link" size="small" icon={<UndoOutlined />} style={{ padding: 0 }}>
                      重置为默认模板
                    </Button>
                  </Popconfirm>
                ) : (
                  <Button type="link" size="small" icon={<UndoOutlined />} style={{ padding: 0 }} onClick={handleResetTemplate}>
                    重置为默认模板
                  </Button>
                )}
              </Space>
            </div>
            <Form.Item
              name="executor_config"
              style={{ marginBottom: 0 }}
              extra='支持 JSON5（// 注释、单引号、尾逗号）。保存时由服务端校验；脱敏字段保持 "******" 或留空即保留原密钥'
              rules={[
                {
                  validator(_, value) {
                    const text = typeof value === 'string' ? value.trim() : '';
                    if (!text) {
                      if (currentMeta?.config_required) {
                        return Promise.reject(new Error('请填写执行器配置 (JSON5)'));
                      }
                      return Promise.resolve();
                    }
                    try {
                      const parsed = JSON5.parse(text);
                      if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
                        return Promise.reject(new Error('执行器配置必须是 JSON5 对象（以 { ... } 包裹）'));
                      }
                      return Promise.resolve();
                    } catch (err) {
                      const rawMsg = err instanceof Error ? err.message : String(err);
                      const cleanMsg = rawMsg.replace(/^JSON5:\s*/i, '');
                      return Promise.reject(new Error(`JSON5 语法错误: ${cleanMsg}`));
                    }
                  },
                },
              ]}
            >
              <Input.TextArea
                rows={12}
                spellCheck={false}
                placeholder="请输入合法的 JSON5 对象配置"
                style={{
                  fontFamily: "'SF Mono', 'Consolas', 'Monaco', 'Courier New', monospace",
                  fontSize: 13,
                  lineHeight: 1.6,
                }}
              />
            </Form.Item>
          </div>
        ) : (
          <div style={{ marginBottom: 16 }}>
            <Form.Item name="executor_config" hidden>
              <Input />
            </Form.Item>
            <Space size={8}>
              <Text type="secondary" style={{ fontSize: 12 }}>
                当前执行器无需填写额外连接配置
              </Text>
              <Button type="link" size="small" style={{ padding: 0, fontSize: 12 }} onClick={handleExpandOptional}>
                展开执行器配置 (JSON5)
              </Button>
            </Space>
          </div>
        )}
        <Form.Item name="description" label="任务描述">
          <Input.TextArea rows={2} placeholder="可选,任务的说明备注" />
        </Form.Item>
        <Form.Item name="job_params" label="任务参数(job_params)">
          <Input.TextArea rows={3} placeholder="随每次执行下发的参数字符串" />
        </Form.Item>
        <Form.Item name="callback_url" label="回调 URL(可选)">
          <Input placeholder="https://example.com/hook(状态变化时 POST 通知,至少一次)" />
        </Form.Item>
        <Form.Item label="回调 Headers(可选)" tooltip="任务级默认回调 HTTP Headers,推送回调时自动附带(单次触发可覆盖)">
          <Form.List name="callback_header_list">
            {(fields, { add, remove }) => (
              <>
                {fields.map(({ key, name, ...restField }) => (
                  <Space key={key} style={{ display: 'flex', marginBottom: 8 }} align="baseline">
                    <Form.Item
                      {...restField}
                      name={[name, 'key']}
                      rules={[
                        { required: true, whitespace: true, message: '请输入 Header 名称' },
                        {
                          validator(_, value) {
                            const cur = String(value ?? '').trim().toLowerCase();
                            if (!cur) return Promise.resolve();
                            const list = (props.form.getFieldValue('callback_header_list') as Array<{ key?: string }> | undefined) || [];
                            const count = list.filter((it) => String(it?.key ?? '').trim().toLowerCase() === cur).length;
                            return count > 1 ? Promise.reject(new Error('Header 名称重复')) : Promise.resolve();
                          },
                        },
                      ]}
                      style={{ marginBottom: 0, width: 260 }}
                    >
                      <Input placeholder="Header 名称(如 Authorization / X-Api-Key)" />
                    </Form.Item>
                    <Form.Item
                      {...restField}
                      name={[name, 'value']}
                      rules={[{ required: true, message: '请输入 Header 值' }]}
                      style={{ marginBottom: 0, width: 480 }}
                    >
                      <Input placeholder="Header 值" />
                    </Form.Item>
                    <MinusCircleOutlined onClick={() => remove(name)} />
                  </Space>
                ))}
                <Button type="dashed" onClick={() => add()} block icon={<PlusOutlined />}>
                  添加回调 Header
                </Button>
              </>
            )}
          </Form.List>
        </Form.Item>
        <div className="form-grid">
          {executeType === 'http' ? (
            <Form.Item name="tag" label="标签(worker 匹配)">
              <Input placeholder="如 gpu / highmem" />
            </Form.Item>
          ) : (
            <Form.Item name="tag" hidden>
              <Input />
            </Form.Item>
          )}
          <Form.Item name="timeout_sec" label="超时秒数" tooltip="0 表示不限执行超时">
            <InputNumber min={0} className="full" />
          </Form.Item>
          <Form.Item name="max_concurrency" label="最大并发">
            <InputNumber min={1} className="full" />
          </Form.Item>
          <Form.Item name="max_wait_seconds" label="排队等待秒">
            <InputNumber min={0} className="full" />
          </Form.Item>
          <Form.Item name="retry_count" label="重试次数">
            <InputNumber min={0} className="full" />
          </Form.Item>
          <Form.Item name="retry_interval_sec" label="重试间隔秒" tooltip="重试间隔基数(0=默认 1s):固定模式=每次等待值;指数模式=退避基数">
            <InputNumber min={0} className="full" />
          </Form.Item>
          <Form.Item name="retry_jitter" label="抖动因子" tooltip="留空=固定重试(不退避);填 1=指数退避(1/2/4/8/16×间隔);填 0.5:1=指数退避+50%~100%抖动">
            <Input placeholder="1 或 0.5:1" />
          </Form.Item>
          <Form.Item name="retry_max_backoff_sec" label="退避上限秒" tooltip="退避间隔封顶值;0=默认 1800(30min)">
            <InputNumber min={0} className="full" />
          </Form.Item>
          <Form.Item name="default_priority" label="默认优先级">
            <InputNumber className="full" />
          </Form.Item>
          <Form.Item name="enabled" label="启用" valuePropName="checked">
            <Switch />
          </Form.Item>
        </div>
      </Form>
    </Modal>
  );
}
