import type { ReactNode } from 'react';

export type IconName =
  | 'home'
  | 'dashboard'
  | 'table'
  | 'comment'
  | 'bell'
  | 'database'
  | 'search'
  | 'menu'
  | 'chevronDown'
  | 'chevronLeft'
  | 'chevronRight'
  | 'close'
  | 'refresh'
  | 'info'
  | 'check'
  | 'sortAsc'
  | 'sortDesc'
  | 'sort'
  | 'chart'
  | 'warning'
  | 'box'
  | 'calendar'
  | 'filter'
  | 'external'
  // Icon của 5 nhóm sản phẩm (tự vẽ, cùng nét với bộ icon trên)
  | 'plug'
  | 'wireless'
  | 'battery'
  | 'cable'
  | 'phone';

const paths: Record<IconName, ReactNode> = {
  home: <path d="M3 10.5 12 3l9 7.5V20a1 1 0 0 1-1 1h-5v-6H9v6H4a1 1 0 0 1-1-1z" />,
  dashboard: (
    <>
      <rect x="3" y="3" width="8" height="10" rx="1.5" />
      <rect x="13" y="3" width="8" height="6" rx="1.5" />
      <rect x="13" y="11" width="8" height="10" rx="1.5" />
      <rect x="3" y="15" width="8" height="6" rx="1.5" />
    </>
  ),
  table: (
    <>
      <rect x="3" y="4" width="18" height="16" rx="2" />
      <path d="M3 9h18M3 14.5h18M9 9v11" />
    </>
  ),
  comment: (
    <>
      <path d="M20 12a8 8 0 0 1-11.6 7.1L4 20l1-4A8 8 0 1 1 20 12Z" />
      <path d="M8.5 11h7M8.5 14.5h4" />
    </>
  ),
  bell: <path d="M18 9a6 6 0 1 0-12 0c0 6-2.5 7.5-2.5 7.5h17S18 15 18 9ZM10 20a2 2 0 0 0 4 0" />,
  database: (
    <>
      <ellipse cx="12" cy="5.5" rx="7.5" ry="2.5" />
      <path d="M4.5 5.5v13c0 1.4 3.4 2.5 7.5 2.5s7.5-1.1 7.5-2.5v-13M4.5 12c0 1.4 3.4 2.5 7.5 2.5s7.5-1.1 7.5-2.5" />
    </>
  ),
  search: (
    <>
      <circle cx="11" cy="11" r="6.5" />
      <path d="m16 16 4.5 4.5" />
    </>
  ),
  menu: <path d="M4 6.5h16M4 12h16M4 17.5h16" />,
  chevronDown: <path d="m6 9 6 6 6-6" />,
  chevronLeft: <path d="m15 6-6 6 6 6" />,
  chevronRight: <path d="m9 6 6 6-6 6" />,
  close: <path d="m6 6 12 12M18 6 6 18" />,
  refresh: (
    <>
      <path d="M20 11a8 8 0 0 0-14.3-4.6L4 8" />
      <path d="M4 4v4h4M4 13a8 8 0 0 0 14.3 4.6L20 16" />
      <path d="M20 20v-4h-4" />
    </>
  ),
  info: (
    <>
      <circle cx="12" cy="12" r="9" />
      <path d="M12 11v5.5M12 7.5h.01" />
    </>
  ),
  check: <path d="m5 12.5 4.5 4.5L19 7.5" />,
  sortAsc: <path d="m7 14 5-5 5 5" />,
  sortDesc: <path d="m7 10 5 5 5-5" />,
  sort: <path d="m8 9.5 4-4 4 4M8 14.5l4 4 4-4" />,
  chart: (
    <>
      <path d="M4 20V4M4 20h16" />
      <path d="M8 16v-5M12 16V8M16 16v-3" />
    </>
  ),
  warning: (
    <>
      <path d="M12 3.5 2.5 20h19z" />
      <path d="M12 10v4.5M12 17.5h.01" />
    </>
  ),
  box: (
    <>
      <path d="m4 7.5 8-4.5 8 4.5v9L12 21l-8-4.5z" />
      <path d="m4 7.5 8 4.5 8-4.5M12 12v9" />
    </>
  ),
  calendar: (
    <>
      <rect x="3.5" y="5" width="17" height="15" rx="2" />
      <path d="M3.5 10h17M8 3v4M16 3v4" />
    </>
  ),
  filter: <path d="M4 5h16l-6.5 7.5V19l-3 1.5v-8z" />,
  external: <path d="M14 4h6v6M20 4l-9 9M18 14v5a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V7a1 1 0 0 1 1-1h5" />,
  // Sạc có dây: phích cắm hai chân
  plug: <path d="M9 2.5v4.5M15 2.5v4.5M6.5 7h11v3.5a5.5 5.5 0 0 1-11 0zM12 16v5.5" />,
  // Sạc không dây: đế sạc và sóng
  wireless: (
    <>
      <path d="M5.5 9.5a9 9 0 0 1 13 0M8.3 12.3a5 5 0 0 1 7.4 0" />
      <rect x="4" y="17" width="16" height="4" rx="2" />
    </>
  ),
  // Pin dự phòng: thân pin có tia sét
  battery: (
    <>
      <rect x="2.5" y="7" width="17" height="10" rx="2.2" />
      <path d="M22 10.5v3M11.8 9.2 9.4 12.4h3.4l-2.4 3.2" />
    </>
  ),
  // Cáp sạc: hai đầu cắm nối bằng dây
  cable: (
    <>
      <rect x="4.5" y="2.5" width="6" height="6.5" rx="1.5" />
      <rect x="13.5" y="15" width="6" height="6.5" rx="1.5" />
      <path d="M7.5 9v3.5a4 4 0 0 0 4 4h2" />
    </>
  ),
  // Ốp điện thoại: điện thoại có cụm camera
  phone: (
    <>
      <rect x="6" y="2.5" width="12" height="19" rx="3" />
      <path d="M8.8 5.6h2.2M10.5 18.5h3" />
    </>
  ),
};

export function Icon({ name, title }: { name: IconName; title?: string }) {
  return (
    <svg
      viewBox="0 0 24 24"
      width="16"
      height="16"
      fill="none"
      stroke="currentColor"
      strokeWidth="1.8"
      strokeLinecap="round"
      strokeLinejoin="round"
      aria-hidden={title ? undefined : true}
      role={title ? 'img' : undefined}
    >
      {title && <title>{title}</title>}
      {paths[name]}
    </svg>
  );
}

/** Logo của ứng dụng (tự thiết kế, không dùng logo Metabase). */
export function LogoMark() {
  return (
    <svg className="logo-mark" viewBox="0 0 28 28" aria-hidden="true">
      <rect width="28" height="28" rx="7" fill="currentColor" />
      <rect x="7" y="14" width="3.5" height="7" rx="1" fill="#fff" />
      <rect x="12.25" y="9" width="3.5" height="12" rx="1" fill="#fff" />
      <rect x="17.5" y="6" width="3.5" height="15" rx="1" fill="#fff" opacity="0.75" />
    </svg>
  );
}
