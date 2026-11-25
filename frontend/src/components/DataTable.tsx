import { useMemo, useState, type ReactNode } from 'react';

import { Icon } from './Icon';

export type Column<T> = {
  key: string;
  header: string;
  render: (row: T) => ReactNode;
  /** Giá trị dùng để sắp xếp; không có thì cột không sắp xếp được */
  sortValue?: (row: T) => string | number | null;
  numeric?: boolean;
  /** Không xuống dòng (ngày tháng, mã) */
  nowrap?: boolean;
  width?: number | string;
};

/**
 * Bảng kiểu Metabase: tiêu đề đậm màu phụ, dòng mảnh, số căn phải, bấm tiêu đề để sắp xếp,
 * chân bảng "Hiển thị N dòng".
 */
export function DataTable<T>({
  columns,
  rows,
  rowKey,
  onRowClick,
  footer,
  maxHeight,
}: {
  columns: Column<T>[];
  rows: T[];
  rowKey: (row: T) => string;
  onRowClick?: (row: T) => void;
  footer?: ReactNode;
  maxHeight?: number;
}) {
  const [sort, setSort] = useState<{ key: string; dir: 1 | -1 } | null>(null);

  const sorted = useMemo(() => {
    if (!sort) return rows;
    const column = columns.find((c) => c.key === sort.key);
    if (!column?.sortValue) return rows;
    return [...rows].sort((a, b) => {
      const va = column.sortValue!(a);
      const vb = column.sortValue!(b);
      if (va === vb) return 0;
      if (va === null) return 1; // giá trị trống luôn ở cuối
      if (vb === null) return -1;
      return (va < vb ? -1 : 1) * sort.dir;
    });
  }, [rows, columns, sort]);

  const toggleSort = (key: string) =>
    setSort((current) =>
      current?.key === key ? (current.dir === 1 ? { key, dir: -1 } : null) : { key, dir: 1 },
    );

  return (
    <>
      <div className="table-wrap" style={maxHeight ? { maxHeight } : undefined}>
        <table className="mb-table">
          <thead>
            <tr>
              {columns.map((column) => (
                <th
                  key={column.key}
                  className={column.numeric ? 'num' : undefined}
                  style={column.width ? { width: column.width } : undefined}
                  aria-sort={
                    sort?.key === column.key ? (sort.dir === 1 ? 'ascending' : 'descending') : undefined
                  }
                >
                  {column.sortValue ? (
                    <button type="button" onClick={() => toggleSort(column.key)}>
                      {column.header}
                      {sort?.key === column.key && <Icon name={sort.dir === 1 ? 'sortAsc' : 'sortDesc'} />}
                    </button>
                  ) : (
                    column.header
                  )}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {sorted.map((row) => (
              <tr
                key={rowKey(row)}
                className={onRowClick ? 'clickable' : undefined}
                onClick={onRowClick ? () => onRowClick(row) : undefined}
              >
                {columns.map((column) => (
                  <td
                    key={column.key}
                    className={[column.numeric && 'num', column.nowrap && 'nowrap'].filter(Boolean).join(' ') || undefined}
                  >
                    {column.render(row)}
                  </td>
                ))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <div className="table-footer">{footer ?? `Hiển thị ${rows.length} dòng`}</div>
    </>
  );
}
