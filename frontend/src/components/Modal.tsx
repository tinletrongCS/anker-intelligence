import { useEffect, useId, useRef, type KeyboardEvent, type ReactNode } from 'react';

import { Icon, type IconName } from './Icon';

/**
 * Modal dùng <dialog> gốc của trình duyệt: Esc để đóng, giữ focus bên trong, nền mờ phía sau.
 * Bấm ra ngoài khung cũng đóng. Trạng thái mở nên lưu trên URL (useModalParam) để chia sẻ link và nút Back đóng modal.
 */
export function Modal({
  title,
  subtitle,
  icon,
  headerActions,
  footer,
  children,
  onClose,
  wide = false,
  flush = false,
  onKeyDown,
}: {
  title: ReactNode;
  subtitle?: ReactNode;
  icon?: IconName;
  headerActions?: ReactNode;
  footer?: ReactNode;
  children: ReactNode;
  onClose: () => void;
  wide?: boolean;
  /** Bỏ lề trong thân modal (nội dung tự có lề, vd. danh sách trường chi tiết) */
  flush?: boolean;
  onKeyDown?: (event: KeyboardEvent<HTMLDialogElement>) => void;
}) {
  const ref = useRef<HTMLDialogElement>(null);
  const titleId = useId();

  useEffect(() => {
    const dialog = ref.current;
    if (dialog && !dialog.open) dialog.showModal();
  }, []);

  return (
    <dialog
      ref={ref}
      className={`modal ${wide ? 'modal-wide' : ''}`}
      aria-labelledby={titleId}
      onClose={onClose}
      onKeyDown={onKeyDown}
      // Bấm vào nền mờ: sự kiện rơi vào chính <dialog> vì nội dung phủ kín khung
      onClick={(event) => {
        if (event.target === event.currentTarget) ref.current?.close();
      }}
    >
      <header className="modal-header">
        {icon ? (
          <span className="modal-symbol">
            <Icon name={icon} />
          </span>
        ) : (
          <span />
        )}
        <div className="modal-heading">
          <h2 id={titleId}>{title}</h2>
          {subtitle && <div className="modal-subtitle">{subtitle}</div>}
        </div>
        <div className="modal-header-actions">
          {headerActions}
          <button type="button" className="icon-btn" aria-label="Đóng" onClick={() => ref.current?.close()}>
            <Icon name="close" />
          </button>
        </div>
      </header>
      <div className={`modal-body ${flush ? 'flush' : ''}`}>{children}</div>
      {footer && <footer className="modal-footer">{footer}</footer>}
    </dialog>
  );
}
