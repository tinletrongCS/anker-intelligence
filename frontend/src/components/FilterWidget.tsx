import { useEffect, useId, useMemo, useRef, useState } from 'react';

import { Icon } from './Icon';
import { number } from '../lib/format.mjs';

export type FilterOption = { value: string; label: string };

export function FilterResultCount({ count, unit = 'kết quả' }: { count: number; unit?: string }) {
  return <span className="muted" role="status">Có {number(count)} {unit} phù hợp với bộ lọc</span>;
}

// Danh sách dài hơn ngưỡng này thì có ô tìm kiếm (vd. 273 sản phẩm)
const SEARCH_THRESHOLD = 8;

/** Bỏ dấu tiếng Việt để gõ "pin du phong" vẫn tìm ra "Pin dự phòng". */
export const normalizeText = (value: string) =>
  value
    .normalize('NFD')
    .replace(/[̀-ͯ]/g, '')
    .replace(/đ/g, 'd')
    .replace(/Đ/g, 'D')
    .toLowerCase();

/**
 * Widget bộ lọc kiểu Metabase: nút hiện tên bộ lọc, khi có giá trị thì đổi sang màu "filter" và có nút xóa.
 * Bấm vào mở popover danh sách giá trị (một lựa chọn); danh sách dài thì có ô tìm kiếm.
 */
export function FilterWidget({
  label,
  value,
  options,
  onChange,
  clearable = true,
  icon = 'filter',
}: {
  label: string;
  value: string;
  options: FilterOption[];
  onChange: (value: string) => void;
  clearable?: boolean;
  icon?: 'filter' | 'calendar';
}) {
  const [open, setOpen] = useState(false);
  const [query, setQuery] = useState('');
  const root = useRef<HTMLDivElement>(null);
  const listId = useId();
  const selected = options.find((o) => o.value === value);
  const active = Boolean(value) && clearable;
  const searchable = options.length > SEARCH_THRESHOLD;
  const visible = useMemo(() => {
    if (!query) return options;
    const term = normalizeText(query.trim());
    return options.filter((o) => normalizeText(o.label).includes(term));
  }, [options, query]);

  useEffect(() => {
    if (!open) setQuery('');
  }, [open]);

  useEffect(() => {
    if (!open) return;
    const onDocument = (event: MouseEvent) => {
      if (!root.current?.contains(event.target as Node)) setOpen(false);
    };
    const onKey = (event: KeyboardEvent) => {
      if (event.key === 'Escape') setOpen(false);
    };
    document.addEventListener('mousedown', onDocument);
    document.addEventListener('keydown', onKey);
    return () => {
      document.removeEventListener('mousedown', onDocument);
      document.removeEventListener('keydown', onKey);
    };
  }, [open]);

  const choose = (next: string) => {
    onChange(next);
    setOpen(false);
  };

  return (
    <div className="filter" ref={root}>
      <button
        type="button"
        className={`filter-widget ${active ? 'active' : ''}`}
        aria-haspopup="listbox"
        aria-expanded={open}
        aria-controls={listId}
        title={selected ? selected.label : undefined}
        onClick={() => setOpen((v) => !v)}
      >
        <Icon name={icon} />
        <span className="filter-label">
          {selected ? (clearable ? `${label}: ${selected.label}` : selected.label) : label}
        </span>
        {active ? (
          <span
            className="filter-clear"
            role="button"
            tabIndex={0}
            aria-label={`Xóa bộ lọc ${label}`}
            onClick={(event) => {
              event.stopPropagation();
              choose('');
            }}
            onKeyDown={(event) => {
              if (event.key === 'Enter' || event.key === ' ') {
                event.preventDefault();
                event.stopPropagation();
                choose('');
              }
            }}
          >
            <Icon name="close" />
          </span>
        ) : (
          <Icon name="chevronDown" />
        )}
      </button>
      {open && (
        <div className="popover" role="listbox" id={listId} aria-label={label}>
          {searchable ? (
            <div className="popover-search">
              <input
                type="search"
                autoFocus
                value={query}
                placeholder={`Tìm trong ${options.length} ${label.toLowerCase()}…`}
                aria-label={`Tìm ${label.toLowerCase()}`}
                onChange={(event) => setQuery(event.target.value)}
              />
            </div>
          ) : (
            <div className="popover-title">{label}</div>
          )}
          {clearable && !query && (
            <button type="button" className="option" role="option" aria-selected={!value} onClick={() => choose('')}>
              <span className="option-label">Tất cả</span>
              {!value && <Icon name="check" />}
            </button>
          )}
          {visible.map((option) => (
            <button
              type="button"
              key={option.value}
              className="option"
              role="option"
              aria-selected={option.value === value}
              title={option.label}
              onClick={() => choose(option.value)}
            >
              <span className="option-label">{option.label}</span>
              {option.value === value && <Icon name="check" />}
            </button>
          ))}
          {visible.length === 0 && <div className="popover-empty">Không có kết quả phù hợp</div>}
        </div>
      )}
    </div>
  );
}
