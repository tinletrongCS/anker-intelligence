import { useEffect, useId, useRef, useState } from 'react';

import { Icon } from './Icon';

export type FilterOption = { value: string; label: string };

/**
 * Widget bộ lọc kiểu Metabase: nút hiện tên bộ lọc, khi có giá trị thì đổi sang màu "filter" và có nút xóa.
 * Bấm vào mở popover danh sách giá trị (một lựa chọn).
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
  const root = useRef<HTMLDivElement>(null);
  const listId = useId();
  const selected = options.find((o) => o.value === value);
  const active = Boolean(value) && clearable;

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
        onClick={() => setOpen((v) => !v)}
      >
        <Icon name={icon} />
        <span>{selected ? (clearable ? `${label}: ${selected.label}` : selected.label) : label}</span>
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
          <div className="popover-title">{label}</div>
          {clearable && (
            <button type="button" className="option" role="option" aria-selected={!value} onClick={() => choose('')}>
              Tất cả {!value && <Icon name="check" />}
            </button>
          )}
          {options.map((option) => (
            <button
              type="button"
              key={option.value}
              className="option"
              role="option"
              aria-selected={option.value === value}
              onClick={() => choose(option.value)}
            >
              {option.label}
              {option.value === value && <Icon name="check" />}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}
