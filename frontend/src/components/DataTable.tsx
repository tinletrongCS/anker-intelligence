import { useEffect, useMemo, useState, type CSSProperties, type ReactNode } from 'react';

import { number } from '../lib/format.mjs';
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
  /** Độ rộng cột; với layout="fixed", cột không đặt width chia nhau phần còn lại */
  width?: number | string;
};

const PAGE_SIZES = [10, 25, 50, 100];
export type TableSort = { key: string; dir: 1 | -1 } | null;

/**
 * Bảng kiểu Metabase: tiêu đề đậm màu phụ, dòng mảnh, số căn phải, bấm tiêu đề để sắp xếp.
 *
 * Mặc định phân trang ở phía client (25 dòng mỗi trang, chọn được 10/25/50/100) khi số dòng vượt một trang.
 * Bảng phân trang ở phía API (vd. danh sách đánh giá dùng cursor) truyền `paginate={false}` và tự vẽ `pager`.
 * `layout="fixed"` giữ độ rộng cột theo `width`, nội dung dài được cắt bằng <Truncate> nên mọi hàng cao bằng nhau.
 */
export function DataTable<T>({
  columns,
  rows,
  rowKey,
  onRowClick,
  footer,
  pager,
  maxHeight,
  paginate = true,
  defaultPageSize = 25,
  layout = 'auto',
  rowHeight,
  minWidth,
  activeRowKey,
  sort: externalSort,
  onSortChange,
}: {
  columns: Column<T>[];
  rows: T[];
  rowKey: (row: T) => string;
  onRowClick?: (row: T) => void;
  /** Nội dung bên trái chân bảng; mặc định là "Hiển thị x–y / N dòng" */
  footer?: ReactNode;
  /** Nút phân trang tự vẽ (phân trang phía API) */
  pager?: ReactNode;
  maxHeight?: number | string;
  paginate?: boolean;
  defaultPageSize?: number;
  layout?: 'auto' | 'fixed';
  rowHeight?: number;
  /** Bề rộng tối thiểu của bảng; màn hẹp hơn thì cuộn ngang thay vì bóp cột nội dung */
  minWidth?: number;
  /** Hàng đang mở (vd. trong modal) được tô nổi */
  activeRowKey?: string | null;
  sort?: TableSort;
  onSortChange?: (sort: TableSort) => void;
}) {
  const [localSort, setSort] = useState<TableSort>(null);
  const sort = externalSort === undefined ? localSort : externalSort;
  const [pageSize, setPageSize] = useState(defaultPageSize);
  const [page, setPage] = useState(0);

  const sorted = useMemo(() => {
    if (!sort || onSortChange) return rows;
    const column = columns.find((c) => c.key === sort.key);
    if (!column?.sortValue) return rows;
    return [...rows].sort((a, b) => {
      const va = column.sortValue!(a);
      const vb = column.sortValue!(b);
      if (va === vb) return 0;
      if (va === null) return 1; // giá trị trống luôn ở cuối
      if (vb === null) return -1;
      if (typeof va === 'string' && typeof vb === 'string') return va.localeCompare(vb, 'vi') * sort.dir;
      return (va < vb ? -1 : 1) * sort.dir;
    });
  }, [rows, columns, sort, onSortChange]);

  // Ít hơn một trang thì không hiện nút phân trang. So với min(...) để người dùng đã đổi số dòng vẫn đổi lại được.
  const paginating = paginate && rows.length > Math.min(pageSize, defaultPageSize);
  const pageCount = paginating ? Math.max(1, Math.ceil(sorted.length / pageSize)) : 1;
  const current = Math.min(page, pageCount - 1);
  const visible = paginating ? sorted.slice(current * pageSize, (current + 1) * pageSize) : sorted;

  // Dữ liệu (bộ lọc) hoặc cách sắp xếp đổi thì về trang đầu. Không dựa vào identity của mảng rows:
  // nhiều trang truyền rows={items.filter(...)} tạo mảng mới mỗi lần render.
  const signature = `${rows.length}:${rows[0] ? rowKey(rows[0]) : ''}:${sort?.key ?? ''}:${sort?.dir ?? ''}`;
  useEffect(() => setPage(0), [signature, pageSize]);

  const toggleSort = (key: string) => {
    const next: TableSort = sort?.key === key ? (sort.dir === 1 ? { key, dir: -1 } : null) : { key, dir: 1 };
    if (onSortChange) onSortChange(next);
    else setSort(next);
  };

  const first = sorted.length === 0 ? 0 : current * pageSize + 1;
  const last = paginating ? Math.min(sorted.length, (current + 1) * pageSize) : sorted.length;
  const info = paginating
    ? `Hiển thị ${number(first)}–${number(last)} / ${number(sorted.length)} dòng`
    : `Hiển thị ${number(sorted.length)} dòng`;

  const wrapStyle: CSSProperties | undefined = maxHeight ? { maxHeight } : undefined;
  return (
    <>
      <div className="table-wrap" style={wrapStyle}>
        <table className={`mb-table ${layout === 'fixed' ? 'fixed' : ''}`} style={minWidth ? { minWidth } : undefined}>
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
                    <button
                      type="button"
                      className={sort?.key === column.key ? 'sorted' : undefined}
                      onClick={() => toggleSort(column.key)}
                      title={
                        sort?.key !== column.key
                          ? 'Sắp xếp tăng dần'
                          : sort.dir === 1
                            ? 'Đang tăng dần, bấm để giảm dần'
                            : 'Đang giảm dần, bấm để bỏ sắp xếp'
                      }
                    >
                      {column.header}
                      <Icon name={sort?.key === column.key ? (sort.dir === 1 ? 'sortAsc' : 'sortDesc') : 'sort'} />
                    </button>
                  ) : (
                    column.header
                  )}
                </th>
              ))}
            </tr>
          </thead>
          <tbody>
            {visible.map((row) => {
              const key = rowKey(row);
              return (
                <tr
                  key={key}
                  className={[onRowClick && 'clickable', activeRowKey === key && 'active'].filter(Boolean).join(' ') || undefined}
                  style={rowHeight ? { height: rowHeight } : undefined}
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
              );
            })}
          </tbody>
        </table>
      </div>
      <div className="table-footer">
        <span className="table-footer-info">{footer ?? info}</span>
        {paginating && (
          <>
            <label className="page-size">
              Số dòng mỗi trang
              <select value={pageSize} onChange={(event) => setPageSize(Number(event.target.value))}>
                {PAGE_SIZES.map((size) => (
                  <option key={size} value={size}>
                    {size}
                  </option>
                ))}
              </select>
            </label>
            <span className="pager">
              <button
                type="button"
                className="icon-btn"
                onClick={() => setPage(current - 1)}
                disabled={current === 0}
                aria-label="Trang trước"
              >
                <Icon name="chevronLeft" />
              </button>
              <span className="page-indicator">
                Trang {number(current + 1)}/{number(pageCount)}
              </span>
              <button
                type="button"
                className="icon-btn"
                onClick={() => setPage(current + 1)}
                disabled={current >= pageCount - 1}
                aria-label="Trang sau"
              >
                <Icon name="chevronRight" />
              </button>
            </span>
          </>
        )}
        {pager}
      </div>
    </>
  );
}
