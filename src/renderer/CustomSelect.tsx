import {
  useCallback,
  useEffect,
  useId,
  useLayoutEffect,
  useRef,
  useState,
  type CSSProperties,
  type KeyboardEvent,
} from "react";
import { createPortal } from "react-dom";

export interface CustomSelectOption {
  value: string;
  label: string;
  disabled?: boolean;
}

interface CustomSelectProps {
  id: string;
  value: string;
  options: readonly CustomSelectOption[];
  onChange: (value: string) => void;
  placeholder?: string;
  disabled?: boolean;
  className?: string;
}

/**
 * An in-window select control. Unlike a native <select>, its option list is
 * rendered in the document so CEF does not need to open a GTK native popup.
 */
export function CustomSelect({
  id,
  value,
  options,
  onChange,
  placeholder = "Select an option",
  disabled = false,
  className = "",
}: CustomSelectProps) {
  const generatedId = useId();
  const controlId = id || `mesh-select-${generatedId}`;
  const listboxId = `${controlId}-listbox`;
  const triggerRef = useRef<HTMLButtonElement>(null);
  const menuRef = useRef<HTMLDivElement>(null);
  const [open, setOpen] = useState(false);
  const [activeValue, setActiveValue] = useState(value);
  const [menuStyle, setMenuStyle] = useState<CSSProperties>({});

  const selectableOptions = options.filter((option) => !option.disabled);
  const selectedOption = options.find((option) => option.value === value);
  const activeIndex = options.findIndex((option) => option.value === activeValue);

  const openAtCurrentValue = useCallback(() => {
    const current = selectableOptions.find((option) => option.value === value);
    setActiveValue((current ?? selectableOptions[0])?.value ?? "");
    setOpen(true);
  }, [selectableOptions, value]);

  const close = useCallback(() => setOpen(false), []);

  const chooseOption = useCallback((option: CustomSelectOption) => {
    if (option.disabled) return;
    onChange(option.value);
    setOpen(false);
    triggerRef.current?.focus();
  }, [onChange]);

  const moveActive = useCallback((direction: -1 | 1) => {
    if (selectableOptions.length === 0) return;
    const currentIndex = selectableOptions.findIndex(
      (option) => option.value === activeValue,
    );
    const nextIndex = currentIndex < 0
      ? (direction === 1 ? 0 : selectableOptions.length - 1)
      : (currentIndex + direction + selectableOptions.length) % selectableOptions.length;
    setActiveValue(selectableOptions[nextIndex]?.value ?? "");
  }, [activeValue, selectableOptions]);

  const handleKeyDown = (event: KeyboardEvent<HTMLButtonElement>) => {
    switch (event.key) {
      case "ArrowDown":
      case "ArrowUp": {
        event.preventDefault();
        if (!open) {
          openAtCurrentValue();
        } else {
          moveActive(event.key === "ArrowDown" ? 1 : -1);
        }
        break;
      }
      case "Home":
        if (selectableOptions.length > 0) {
          event.preventDefault();
          setActiveValue(selectableOptions[0]?.value ?? "");
          setOpen(true);
        }
        break;
      case "End":
        if (selectableOptions.length > 0) {
          event.preventDefault();
          setActiveValue(selectableOptions[selectableOptions.length - 1]?.value ?? "");
          setOpen(true);
        }
        break;
      case "Enter":
      case " ": {
        event.preventDefault();
        if (!open) {
          openAtCurrentValue();
        } else {
          const activeOption = selectableOptions.find(
            (option) => option.value === activeValue,
          );
          if (activeOption) chooseOption(activeOption);
        }
        break;
      }
      case "Escape":
        if (open) {
          event.preventDefault();
          close();
        }
        break;
      case "Tab":
        close();
        break;
      default:
        break;
    }
  };

  useLayoutEffect(() => {
    if (!open) return;

    const updatePosition = () => {
      const rect = triggerRef.current?.getBoundingClientRect();
      if (!rect) return;

      const margin = 8;
      const spaceBelow = Math.max(0, window.innerHeight - rect.bottom - margin);
      const spaceAbove = Math.max(0, rect.top - margin);
      const openAbove = spaceBelow < 180 && spaceAbove > spaceBelow;
      const availableSpace = openAbove ? spaceAbove : spaceBelow;
      const maxHeight = Math.min(280, Math.max(90, availableSpace - 8));
      const width = Math.min(
        Math.max(rect.width, 180),
        Math.max(120, window.innerWidth - margin * 2),
      );
      const left = Math.max(
        margin,
        Math.min(rect.left, window.innerWidth - width - margin),
      );
      const top = openAbove
        ? Math.max(margin, rect.top - maxHeight - 6)
        : Math.min(rect.bottom + 6, window.innerHeight - maxHeight - margin);

      setMenuStyle({ position: "fixed", top, left, width, maxHeight, zIndex: 10000 });
    };

    updatePosition();
    window.addEventListener("resize", updatePosition);
    window.addEventListener("scroll", updatePosition, true);
    return () => {
      window.removeEventListener("resize", updatePosition);
      window.removeEventListener("scroll", updatePosition, true);
    };
  }, [open, options.length]);

  useEffect(() => {
    if (!open) return;

    const handleOutsidePointer = (event: PointerEvent) => {
      const target = event.target;
      if (!(target instanceof Node)) return;
      if (
        !triggerRef.current?.contains(target) &&
        !menuRef.current?.contains(target)
      ) {
        close();
      }
    };

    document.addEventListener("pointerdown", handleOutsidePointer);
    return () => document.removeEventListener("pointerdown", handleOutsidePointer);
  }, [open, close]);

  useEffect(() => {
    if (disabled) setOpen(false);
  }, [disabled]);

  return (
    <>
      <div className={`mesh-select ${className}`.trim()}>
        <button
          ref={triggerRef}
          id={controlId}
          type="button"
          className="mesh-select-trigger"
          disabled={disabled}
          aria-haspopup="listbox"
          aria-expanded={open}
          aria-controls={open ? listboxId : undefined}
          aria-activedescendant={
            open && activeIndex >= 0 ? `${listboxId}-option-${activeIndex}` : undefined
          }
          onClick={() => (open ? close() : openAtCurrentValue())}
          onKeyDown={handleKeyDown}
        >
          <span className="mesh-select-label">
            {selectedOption?.label ?? placeholder}
          </span>
          <span className="mesh-select-chevron" aria-hidden="true">▾</span>
        </button>
      </div>
      {open && typeof document !== "undefined" && createPortal(
        <div
          ref={menuRef}
          id={listboxId}
          className="mesh-select-menu"
          role="listbox"
          aria-labelledby={controlId}
          style={menuStyle}
        >
          {options.map((option, index) => (
            <div
              key={option.value}
              id={`${listboxId}-option-${index}`}
              className="mesh-select-option"
              role="option"
              aria-selected={option.value === value}
              aria-disabled={option.disabled || undefined}
              data-active={option.value === activeValue}
              onMouseEnter={() => {
                if (!option.disabled) setActiveValue(option.value);
              }}
              onMouseDown={(event) => event.preventDefault()}
              onClick={() => chooseOption(option)}
            >
              {option.label}
            </div>
          ))}
        </div>,
        document.body,
      )}
    </>
  );
}
