// Dựng option ECharts theo phong cách Metabase: chữ trục đậm màu phụ, lưới ngang mảnh, chú thích chấm tròn,
// tooltip nền trắng bo góc. Chỉ hiển thị số API trả về, không tính lại KPI.
import { number, percent } from '../lib/format.mjs';
import type { ChartOption } from './EChart';

export const COLORS = {
  brand: '#509ee3',
  text: '#303d46',
  text2: '#656f76',
  text3: '#939a9f',
  border: '#dcdfe0',
  grid: '#ebedee',
  accents: ['#509ee3', '#88bf4d', '#a989c5', '#ef8c8c', '#f9d45c', '#f2a86f', '#98d9d9', '#7172ad'],
  success: '#88bf4d',
  pending: '#f9d45c',
  danger: '#ef8c8c',
  line: '#7172ad',
};

const FONT = '"Inter Variable", system-ui, sans-serif';

const escapeHtml = (value: string) =>
  value.replace(/[&<>"']/g, (ch) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' })[ch]!);

const dot = (color: string) =>
  `<span style="display:inline-block;width:8px;height:8px;border-radius:50%;background:${color};margin-right:6px"></span>`;

const tooltipRow = (color: string, name: string, value: string) =>
  `<div style="display:flex;align-items:center;gap:16px;justify-content:space-between">` +
  `<span>${dot(color)}${escapeHtml(name)}</span><b>${escapeHtml(value)}</b></div>`;

const tooltipTitle = (title: string) => `<div style="font-weight:700;margin-bottom:6px">${escapeHtml(title)}</div>`;

const tooltip = (trigger: 'axis' | 'item' = 'axis') => ({
  trigger,
  confine: true,
  backgroundColor: '#fff',
  borderColor: COLORS.border,
  borderWidth: 1,
  padding: [8, 12],
  textStyle: { color: COLORS.text, fontSize: 12, fontFamily: FONT },
  extraCssText: 'box-shadow:0 4px 20px rgba(0,0,0,.1);border-radius:8px;',
  axisPointer: { type: 'shadow', shadowStyle: { color: 'rgba(80,158,227,0.07)' } },
});

const axisLabel = { color: COLORS.text2, fontSize: 12, fontWeight: 500, fontFamily: FONT };

const categoryAxis = (data: string[]) => ({
  type: 'category',
  data,
  axisLabel: { ...axisLabel, hideOverlap: true },
  axisLine: { lineStyle: { color: COLORS.border } },
  axisTick: { show: false },
});

/** Trục giá trị. Mặc định là trục đếm: chỉ chia vạch số nguyên. */
const valueAxis = (format?: (value: number) => string) => ({
  type: 'value',
  minInterval: format ? undefined : 1,
  axisLabel: { ...axisLabel, fontWeight: 400, formatter: format ?? ((v: number) => number(v)) },
  splitLine: { lineStyle: { color: COLORS.grid } },
  axisLine: { show: false },
  axisTick: { show: false },
});

const legend = {
  top: 0,
  left: 0,
  icon: 'circle',
  itemWidth: 8,
  itemHeight: 8,
  itemGap: 16,
  textStyle: { color: COLORS.text, fontSize: 12, fontWeight: 700, fontFamily: FONT },
};

const base = {
  animationDuration: 300,
  textStyle: { fontFamily: FONT, color: COLORS.text2 },
  color: COLORS.accents,
};

type AxisParam = { dataIndex: number; seriesName: string; color: string; value: number | null; name: string };

/** Biểu đồ thanh ngang ("Row chart" của Metabase). */
export function rowChart(rows: { label: string; value: number; detail?: string; endLabel?: string }[], valueName: string): ChartOption {
  return {
    ...base,
    tooltip: {
      ...tooltip('axis'),
      formatter: (params: AxisParam[]) => {
        const row = rows[params[0].dataIndex];
        return (
          tooltipTitle(row.label) +
          tooltipRow(COLORS.brand, valueName, number(row.value)) +
          (row.detail ? `<div style="color:${COLORS.text2};margin-top:4px">${escapeHtml(row.detail)}</div>` : '')
        );
      },
    },
    grid: { left: 8, right: rows.some((r) => r.endLabel) ? 145 : 40, top: 4, bottom: 4, containLabel: true },
    xAxis: valueAxis(),
    yAxis: { ...categoryAxis(rows.map((r) => r.label)), inverse: true },
    series: [
      {
        type: 'bar',
        name: valueName,
        data: rows.map((r) => r.endLabel ? { value: r.value, label: { formatter: r.endLabel } } : r.value),
        barMaxWidth: 26,
        itemStyle: { color: COLORS.brand },
        emphasis: { itemStyle: { color: '#3b75a8' } },
        label: { show: true, position: 'right', color: COLORS.text, fontWeight: 700, fontSize: 12, fontFamily: FONT },
      },
    ],
  };
}

/** Cột chồng theo trạng thái AI + đường độ phủ (trục phải), kiểu "combo chart". */
export function statusComboChart(
  points: {
    label: string;
    predicted: number;
    pending: number;
    error: number;
    coverage: number | null;
  }[],
): ChartOption {
  const stacks = [
    { name: 'Đã phân tích', key: 'predicted' as const, color: COLORS.brand },
    { name: 'Đang chờ AI', key: 'pending' as const, color: COLORS.pending },
    { name: 'Lỗi AI', key: 'error' as const, color: COLORS.danger },
  ];
  return {
    ...base,
    legend,
    tooltip: {
      ...tooltip('axis'),
      formatter: (params: AxisParam[]) => {
        const point = points[params[0].dataIndex];
        return (
          tooltipTitle(`Kỳ bắt đầu ${point.label}`) +
          stacks.map((s) => tooltipRow(s.color, s.name, number(point[s.key]))).join('') +
          tooltipRow(COLORS.line, 'Độ phủ AI', percent(point.coverage))
        );
      },
    },
    grid: { left: 8, right: 8, top: 36, bottom: 4, containLabel: true },
    xAxis: categoryAxis(points.map((p) => p.label)),
    yAxis: [valueAxis(), { ...valueAxis((v) => percent(v, 0)), min: 0, max: 1, splitLine: { show: false } }],
    series: [
      ...stacks.map((s) => ({
        type: 'bar',
        name: s.name,
        stack: 'status',
        barMaxWidth: 40,
        itemStyle: { color: s.color },
        data: points.map((p) => p[s.key]),
      })),
      {
        type: 'line',
        name: 'Độ phủ AI',
        yAxisIndex: 1,
        data: points.map((p) => p.coverage),
        connectNulls: false,
        symbol: 'circle',
        symbolSize: 7,
        itemStyle: { color: COLORS.line },
        lineStyle: { width: 2.5, color: COLORS.line },
      },
    ],
  };
}

/** Donut có số tổng ở giữa (Pie chart của Metabase). */
export function donutChart(slices: { name: string; value: number; color: string }[], totalLabel: string): ChartOption {
  const total = slices.reduce((sum, s) => sum + s.value, 0);
  return {
    ...base,
    title: {
      text: number(total),
      subtext: totalLabel.toUpperCase(),
      left: '50%',
      top: '34%',
      textAlign: 'center',
      textStyle: { fontSize: 26, fontWeight: 650, color: COLORS.text, fontFamily: FONT },
      subtextStyle: { fontSize: 11, fontWeight: 500, color: COLORS.text2, fontFamily: FONT },
      itemGap: 2,
    },
    tooltip: {
      ...tooltip('item'),
      formatter: (p: { name: string; value: number; color: string }) => tooltipRow(p.color, p.name, number(p.value)),
    },
    // Chú thích nằm dưới, căn giữa: thẻ hẹp (span-4) không còn cắt chữ ở mép phải
    legend: {
      ...legend,
      top: 'auto',
      bottom: 0,
      left: 'center',
      orient: 'horizontal',
      itemGap: 14,
      formatter: (name: string) => `${name}  ${number(slices.find((s) => s.name === name)?.value ?? 0)}`,
    },
    series: [
      {
        type: 'pie',
        center: ['50%', '44%'],
        radius: ['50%', '72%'],
        avoidLabelOverlap: false,
        label: { show: false },
        itemStyle: { borderColor: '#fff', borderWidth: 2 },
        data: slices.map((s) => ({ name: s.name, value: s.value, itemStyle: { color: s.color } })),
      },
    ],
  };
}

/** Nhiều đường theo thời gian; giá trị null để trống (không nối, không coi là 0). */
export function lineTrendChart(
  labels: string[],
  series: { name: string; points: ({ value: number | null; n: number } | null)[] }[],
  options: { percentAxis?: boolean } = {},
): ChartOption {
  const format = options.percentAxis ? (v: number | null) => percent(v) : (v: number | null) => number(v);
  return {
    ...base,
    legend: { ...legend, type: 'scroll' },
    tooltip: {
      ...tooltip('axis'),
      axisPointer: { type: 'line', lineStyle: { color: COLORS.border } },
      formatter: (params: AxisParam[]) =>
        tooltipTitle(`Kỳ bắt đầu ${labels[params[0].dataIndex]}`) +
        params
          .map((p) => {
            const point = series.find((s) => s.name === p.seriesName)?.points[p.dataIndex];
            if (!point) return '';
            return tooltipRow(p.color, p.seriesName, `${format(point.value)} · N=${point.n}`);
          })
          .join(''),
    },
    grid: { left: 8, right: 16, top: 40, bottom: 4, containLabel: true },
    xAxis: { ...categoryAxis(labels), boundaryGap: false },
    yAxis: options.percentAxis ? { ...valueAxis((v) => percent(v, 0)), min: 0, max: 1 } : valueAxis(),
    series: series.map((s, index) => ({
      type: 'line',
      name: s.name,
      data: s.points.map((p) => p?.value ?? null),
      connectNulls: false,
      symbol: 'circle',
      symbolSize: 7,
      lineStyle: { width: 2.5 },
      itemStyle: { color: COLORS.accents[index % COLORS.accents.length] },
    })),
  };
}

/** Cột theo nhóm hoặc cột chồng. */
export function barChart(
  labels: string[],
  series: { name: string; data: (number | null)[]; color?: string }[],
  options: { stacked?: boolean; horizontalLabels?: boolean } = {},
): ChartOption {
  return {
    ...base,
    legend: { ...legend, type: 'scroll' },
    tooltip: {
      ...tooltip('axis'),
      formatter: (params: AxisParam[]) =>
        tooltipTitle(labels[params[0].dataIndex]) +
        params
          .filter((p) => p.value !== null && p.value !== 0)
          .map((p) => tooltipRow(p.color, p.seriesName, number(p.value)))
          .join(''),
    },
    grid: { left: 8, right: 8, top: 40, bottom: 4, containLabel: true },
    xAxis: {
      ...categoryAxis(labels),
      axisLabel: {
        ...axisLabel,
        interval: 0,
        rotate: options.horizontalLabels ? 0 : labels.length > 6 ? 30 : 0,
        width: 110,
        overflow: 'truncate',
      },
    },
    yAxis: valueAxis(),
    series: series.map((s, index) => ({
      type: 'bar',
      name: s.name,
      stack: options.stacked ? 'total' : undefined,
      barMaxWidth: options.stacked ? 44 : 22,
      data: s.data,
      itemStyle: { color: s.color ?? COLORS.accents[index % COLORS.accents.length] },
    })),
  };
}
