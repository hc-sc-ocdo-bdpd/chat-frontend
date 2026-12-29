import { useEffect, useLayoutEffect, useRef, useState, type ReactNode, type RefObject } from 'react'
import { createPortal } from 'react-dom'
import { Check, Copy, X } from 'lucide-react'

export function Icon({
  children,
  label,
  onClick,
  className = '',
  disabled = false,
}: {
  children: ReactNode
  label: string
  onClick?: () => void
  className?: string
  disabled?: boolean
}) {
  return (
    <button
      type="button"
      className={'icon ' + className}
      aria-label={label}
      title={label}
      onClick={onClick}
      disabled={disabled}
    >
      {children}
    </button>
  )
}
export function CopyButton({ value, label = 'Copy' }: { value: string; label?: string }) {
  const [copied, set] = useState(false)
  return (
    <Icon
      label={copied ? 'Copied' : label}
      onClick={async () => {
        try {
          await navigator.clipboard.writeText(value)
          set(true)
          setTimeout(() => set(false), 1500)
        } catch {
          window.prompt('Copy this text', value)
        }
      }}
    >
      {copied ? <Check /> : <Copy />}
    </Icon>
  )
}
export function Dialog({
  title,
  close,
  children,
  wide = false,
}: {
  title: string
  close: () => void
  children: ReactNode
  wide?: boolean
}) {
  const ref = useRef<HTMLDialogElement>(null)
  useLayoutEffect(() => {
    const d = ref.current!
    d.showModal()
    return () => d.close()
  }, [])
  return createPortal(
    <dialog
      ref={ref}
      className={wide ? 'wide' : ''}
      aria-label={title}
      onCancel={close}
      onMouseDown={(e) => {
        if (e.target === ref.current) close()
      }}
    >
      <div className="dialog-inner">
        <div className="dialog-title">
          <h2>{title}</h2>
          <Icon label="Close" onClick={close}>
            <X />
          </Icon>
        </div>
        {children}
      </div>
    </dialog>,
    document.body,
  )
}

export function Popover({
  label,
  trigger,
  children,
  className = '',
  align = 'left',
  disabled = false,
  above = false,
  width = 260,
}: {
  label: string
  trigger: ReactNode
  children: (close: () => void) => ReactNode
  className?: string
  align?: 'left' | 'right'
  disabled?: boolean
  above?: boolean
  width?: number
}) {
  const [open, set] = useState(false)
  const button = useRef<HTMLButtonElement>(null),
    menu = useRef<HTMLDivElement>(null)
  const close = () => set(false)
  useLayoutEffect(() => {
    if (!open) return
    const box = button.current!.getBoundingClientRect(),
      m = menu.current!,
      pad = 9
    const topSpace = box.top - 16,
      below = innerHeight - box.bottom - 16
    const up = above
      ? topSpace >= m.offsetHeight || topSpace > below
      : below < m.offsetHeight && below < topSpace
    m.style.maxHeight = Math.max(100, up ? topSpace : below) + 'px'
    m.style.left =
      Math.max(
        pad,
        Math.min(
          align === 'left' ? box.left : box.right - m.offsetWidth,
          innerWidth - m.offsetWidth - pad,
        ),
      ) + 'px'
    m.style.top = (up ? box.top - 7 - m.offsetHeight : box.bottom + 7) + 'px'
    const dismiss = (e: Event) => {
      if (!m.contains(e.target as Node) && !button.current?.contains(e.target as Node)) close()
    }
    const escape = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        close()
        button.current?.focus()
      }
    }
    document.addEventListener('pointerdown', dismiss)
    window.addEventListener('resize', close)
    document.addEventListener('keydown', escape)
    document.addEventListener('scroll', dismiss, true)
    m.querySelector('button')?.focus({ preventScroll: true })
    return () => {
      document.removeEventListener('pointerdown', dismiss)
      window.removeEventListener('resize', close)
      document.removeEventListener('keydown', escape)
      document.removeEventListener('scroll', dismiss, true)
    }
  }, [open, above, align])
  return (
    <>
      <button
        ref={button}
        type="button"
        className={className}
        disabled={disabled}
        title={label}
        aria-label={label}
        aria-expanded={open}
        onClick={() => set(!open)}
      >
        {trigger}
      </button>
      {open &&
        createPortal(
          <div
            className="popover"
            ref={menu}
            style={{ width }}
            aria-label={label}
            onKeyDown={(e) => {
              if (e.key === 'ArrowDown' || e.key === 'ArrowUp') {
                e.preventDefault()
                const list = [
                  ...menu.current!.querySelectorAll<HTMLButtonElement>('button:not(:disabled)'),
                ]
                list[
                  (list.indexOf(document.activeElement as HTMLButtonElement) +
                    (e.key === 'ArrowUp' ? -1 : 1) +
                    list.length) %
                    list.length
                ]?.focus()
              }
            }}
          >
            {children(close)}
          </div>,
          document.body,
        )}
    </>
  )
}
export function Toggle({
  value,
  set,
  label,
}: {
  value: boolean
  set: (value: boolean) => void
  label: string
}) {
  return (
    <button
      type="button"
      className="switch"
      role="switch"
      aria-label={label}
      aria-checked={value}
      onClick={() => set(!value)}
    >
      <span />
    </button>
  )
}

export function useOutsideDrop(add: (files: File[]) => void, ref: RefObject<HTMLElement | null>) {
  const [drag, setDrag] = useState(false)
  useEffect(() => {
    const target = ref.current
    if (!target) return
    const over = (e: DragEvent) => {
      if (e.dataTransfer?.types.includes('Files')) {
        e.preventDefault()
        setDrag(true)
      }
    }
    const drop = (e: DragEvent) => {
      e.preventDefault()
      setDrag(false)
      if (e.dataTransfer?.files.length) add([...e.dataTransfer.files])
    }
    const leave = (e: DragEvent) => {
      if (!target.contains(e.relatedTarget as Node)) setDrag(false)
    }
    target.addEventListener('dragover', over)
    target.addEventListener('drop', drop)
    target.addEventListener('dragleave', leave)
    return () => {
      target.removeEventListener('dragover', over)
      target.removeEventListener('drop', drop)
      target.removeEventListener('dragleave', leave)
    }
  }, [ref, add])
  return drag
}
