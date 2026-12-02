import { MinusCircleOutlined, PlusOutlined } from '@ant-design/icons';
import { Button, DatePicker, Form, Input, InputNumber, Modal, Select, Space, Switch } from 'antd';
import { scheduleKindOptions } from '../schedule';
import type { JobView, ScheduleKind } from '../types';

export default function JobModal(props: {
  open: boolean;
  confirmLoading?: boolean;
  editingJob?: JobView;
  form: ReturnType<typeof Form.useForm>[0];
  onCancel: () => void;
  onOk: () => void;
}) {
  const kind = Form.useWatch('schedule_kind', props.form) as ScheduleKind | undefined;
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
          <Form.Item name="tag" label="标签(worker 匹配)">
            <Input placeholder="如 gpu / highmem" />
          </Form.Item>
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
