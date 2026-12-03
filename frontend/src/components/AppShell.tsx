import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from 'react';
import { Link, NavLink, useLocation, useNavigate } from 'react-router-dom';

import type { Freshness } from '../api/types';
import { useApi } from '../api/useApi';
import { date, number } from '../lib/format.mjs';
import { Icon, LogoMark, type IconName } from './Icon';
import { NotificationCenter } from './NotificationCenter';

export type Crumb = { label: string; to?: string };

const BreadcrumbContext = createContext<(crumbs: Crumb[]) => void>(() => {});

/** Trang gọi hook này để đặt breadcrumb trên thanh trên cùng. */
export function useBreadcrumbs(crumbs: Crumb[]) {
  const setCrumbs = useContext(BreadcrumbContext);
  const key = JSON.stringify(crumbs);
  useEffect(() => {
    setCrumbs(JSON.parse(key) as Crumb[]);
  }, [key, setCrumbs]);
}

const NAV: { section?: string; items: { to: string; label: string; icon: IconName; end?: boolean }[] }[] = [
  { items: [{ to: '/', label: 'Trang chủ', icon: 'home', end: true }] },
  {
    section: 'Bộ sưu tập',
    items: [
      { to: '/dashboard', label: 'Tổng quan đánh giá', icon: 'dashboard' },
      { to: '/products', label: 'Sản phẩm', icon: 'table' },
      { to: '/reviews', label: 'Đánh giá khách hàng', icon: 'comment' },
      { to: '/alerts', label: 'Việc cần làm', icon: 'bell' },
    ],
  },
  { section: 'Dữ liệu', items: [{ to: '/data', label: 'Danh mục & tình trạng', icon: 'database' }] },
];

const isNarrow = () => window.matchMedia('(max-width: 900px)').matches;

export function AppShell({ children }: { children: ReactNode }) {
  const [crumbs, setCrumbs] = useState<Crumb[]>([]);
  const [sidebarOpen, setSidebarOpen] = useState(() => !isNarrow());
  const [query, setQuery] = useState('');
  const searchRef = useRef<HTMLInputElement>(null);
  const navigate = useNavigate();
  const location = useLocation();
  const freshness = useApi<Freshness>('/system/freshness');

  // Trên màn hình hẹp, sidebar tự đóng khi chuyển trang
  useEffect(() => {
    if (isNarrow()) setSidebarOpen(false);
  }, [location.key]);

  // Ctrl+K (hoặc ⌘K) để tìm kiếm, giống Metabase
  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === 'k') {
        event.preventDefault();
        searchRef.current?.focus();
      }
    };
    document.addEventListener('keydown', onKey);
    return () => document.removeEventListener('keydown', onKey);
  }, []);

  const submitSearch = (event: React.FormEvent) => {
    event.preventDefault();
    const term = query.trim();
    navigate(term ? `/products?q=${encodeURIComponent(term)}` : '/products');
  };

  const dataAsOf = freshness.data?.data_as_of;

  return (
    <BreadcrumbContext.Provider value={setCrumbs}>
      <div className="app">
        <header className="appbar">
          <button
            type="button"
            className="icon-btn"
            onClick={() => setSidebarOpen((v) => !v)}
            aria-label={sidebarOpen ? 'Đóng thanh bên' : 'Mở thanh bên'}
            aria-expanded={sidebarOpen}
          >
            <Icon name="menu" />
          </button>
          <Link to="/" className="appbar-logo">
            <LogoMark />
            <span>Anker Seller Intelligence</span>
          </Link>
          {crumbs.length > 0 && (
            <nav className="breadcrumbs" aria-label="Vị trí">
              {crumbs.map((crumb, index) => (
                <span key={`${crumb.label}-${index}`} style={{ display: 'contents' }}>
                  <span className="breadcrumb-sep">/</span>
                  {crumb.to && index < crumbs.length - 1 ? (
                    <Link to={crumb.to}>{crumb.label}</Link>
                  ) : (
                    <span className="current">{crumb.label}</span>
                  )}
                </span>
              ))}
            </nav>
          )}
          <div className="appbar-spacer" />
          <form className="search" role="search" onSubmit={submitSearch}>
            <Icon name="search" />
            <input
              ref={searchRef}
              value={query}
              onChange={(event) => setQuery(event.target.value)}
              placeholder="Tìm sản phẩm…"
              aria-label="Tìm sản phẩm"
            />
            <span className="kbd">Ctrl K</span>
          </form>
          <div className="freshness-chip" title="Mốc dữ liệu mới nhất đã tính vào bảng Gold">
            <span className={`dot ${dataAsOf ? '' : 'stale'}`} />
            <span>{dataAsOf ? `Cập nhật ${date(dataAsOf)}` : 'Chưa có dữ liệu tổng hợp'}</span>
          </div>
        </header>
        <div className="shell">
          <nav className={`sidebar ${sidebarOpen ? '' : 'collapsed'}`} aria-label="Điều hướng chính">
            {NAV.map((group, index) => (
              <div key={group.section ?? index}>
                {group.section && <div className="nav-section">{group.section}</div>}
                {group.items.map((item) => (
                  <NavLink
                    key={item.to}
                    to={item.to}
                    end={item.end}
                    className={({ isActive }) => `nav-item ${isActive ? 'active' : ''}`}
                  >
                    <Icon name={item.icon} />
                    {item.label}
                  </NavLink>
                ))}
              </div>
            ))}
            {freshness.data ? (
              <Link className="sidebar-footer" to="/reviews?status=pending">
                {number(freshness.data.pending_count)} đánh giá đang chờ AI
              </Link>
            ) : (
              <span className="sidebar-footer">Đang tải trạng thái dữ liệu…</span>
            )}
          </nav>
          <main className="main" id="main">
            {children}
          </main>
        </div>
        <NotificationCenter />
      </div>
    </BreadcrumbContext.Provider>
  );
}
