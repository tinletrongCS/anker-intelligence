import { useEffect, useId, useLayoutEffect, useRef, useState, type CSSProperties, type ReactNode } from 'react';
import { createPortal } from 'react-dom';

const TOOLTIP_MAX_WIDTH = 420;
const GAP = 8;

/**
 * Cắt nội dung dài sau `lines` dòng và thêm "…". Rê chuột (hoặc focus bàn phím) vào phần bị cắt thì hiện tooltip
 * với toàn bộ nội dung. Nội dung vừa đủ chỗ thì không hiện tooltip.
 *
 * `tip`: chữ đầy đủ cho tooltip, cần khi `children` không phải chuỗi (vd. đoạn có tô màu bằng chứng).
 */
export function Truncate({
  children,
  tip,
  lines = 1,
  className,
  always = false,
  ariaLabel,
}: {
  children: ReactNode;
  tip?: string | null;
  lines?: number;
  className?: string;
  /** Luôn hiện tooltip khi rê chuột, kể cả khi không bị cắt (vd. hàng icon cần tên) */
  always?: boolean;
  ariaLabel?: string;
}) {
  const ref = useRef<HTMLSpanElement>(null);
  const [anchor, setAnchor] = useState<DOMRect | null>(null);
  const tooltipId = useId();
  const text = tip ?? (typeof children === 'string' ? children : null);

  const show = () => {
    const el = ref.current;
    if (!el || !text) return;
    const clipped = el.scrollHeight > el.clientHeight + 1 || el.scrollWidth > el.clientWidth + 1;
    if (clipped || always) setAnchor(el.getBoundingClientRect());
  };
  const hide = () => setAnchor(null);

  // Cuộn trang hoặc bảng thì vị trí cũ không còn đúng. Bấm chuột (vd. mở modal từ dòng này) thì tắt luôn,
  // vì modal phủ lên làm ô không còn nhận được mouseleave.
  useEffect(() => {
    if (!anchor) return;
    window.addEventListener('scroll', hide, true);
    window.addEventListener('resize', hide);
    window.addEventListener('pointerdown', hide, true);
    return () => {
      window.removeEventListener('scroll', hide, true);
      window.removeEventListener('resize', hide);
      window.removeEventListener('pointerdown', hide, true);
    };
  }, [anchor]);

  const style = { '--lines': lines } as CSSProperties;
  return (
    <>
      <span
        ref={ref}
        className={`truncate ${lines > 1 ? 'truncate-multi' : ''} ${className ?? ''}`}
        style={style}
        onMouseEnter={show}
        onMouseLeave={hide}
        onFocus={show}
        onBlur={hide}
        aria-describedby={anchor ? tooltipId : undefined}
        aria-label={ariaLabel}
        role={ariaLabel ? 'img' : undefined}
      >
        {children}
      </span>
      {anchor && text && ref.current && <Tooltip id={tooltipId} anchor={anchor} host={ref.current} text={text} />}
    </>
  );
}

function Tooltip({ id, anchor, host, text }: { id: string; anchor: DOMRect; host: HTMLElement; text: string }) {
  const ref = useRef<HTMLDivElement>(null);
  const [position, setPosition] = useState<{ left: number; top: number } | null>(null);

  // Đo tooltip rồi đặt phía trên ô; sát mép trên màn hình thì đặt phía dưới
  useLayoutEffect(() => {
    const el = ref.current;
    if (!el) return;
    const { width, height } = el.getBoundingClientRect();
    const left = Math.max(GAP, Math.min(anchor.left, window.innerWidth - width - GAP));
    const above = anchor.top - height - GAP;
    const top = above >= GAP ? above : Math.min(anchor.bottom + GAP, window.innerHeight - height - GAP);
    setPosition({ left, top });
  }, [anchor]);

  // <dialog> mở bằng showModal nằm ở top layer: tooltip phải nằm trong dialog mới không bị che
  const container = host.closest('dialog') ?? document.body;
  return createPortal(
    <div
      ref={ref}
      id={id}
      role="tooltip"
      className="tooltip"
      style={{
        maxWidth: TOOLTIP_MAX_WIDTH,
        left: position?.left ?? 0,
        top: position?.top ?? 0,
        visibility: position ? 'visible' : 'hidden',
      }}
    >
      {text}
    </div>,
    container,
  );
}
